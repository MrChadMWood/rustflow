//! Trusted handoffs for delivery of one exact pending capture input.
//! No scheduling, eligibility discovery, or automatic replacement.

pub mod ordered_s3;
#[cfg(target_os = "linux")]
mod orders_landing;
#[cfg(target_os = "linux")]
pub use orders_landing::{observe_orders_landing_schema, orders_inbox_reader};

use crate::{
    destination_inbox::{InboxRecovery, InboxWriter},
    protected_consumption::{
        self, DestinationLookup, Dispatch, DispatchError, DispatchResult, HeldLookup,
        ProtectedDestination,
    },
};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    Error,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, GatedConsumptionCommands,
        ProtectedConsumptionIntent,
    },
    native_selection::{CaptureSelection, ExactCaptureRequest},
    native_task::{
        Deployment, Fence, InvocationId, OutcomeStatus, Receipt, Rejection, TaskCommands,
    },
    protected_admission::{ProtectedAdmission, WriteSet},
};
use flow_store::{
    destination_inbox::orders,
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, OrderedCaptureBoundary, OrderedCaptureLoad, SqliteTaskStore,
        capture_order::atomic_group_operation,
    },
};
use std::{io, path::Path, time::Instant};

/// Dispatch one exact, previously declared SQLite ordered consumption.
/// The native reservation checks the retained predecessor and reserves the
/// application and write scopes together. Only a fresh grant permits effects.
pub fn dispatch_ordered_sqlite(
    store: &mut SqliteTaskStore,
    destination: &mut impl ProtectedDestination,
    dispatch: Dispatch<'_, '_>,
    inputs_available: impl FnOnce(&CaptureSelection) -> bool,
) -> Result<DispatchResult, DispatchError<CommandError>> {
    protected_consumption::dispatch_with_reservation(
        store,
        destination,
        dispatch,
        |_, selection| inputs_available(selection),
        |store, d, declaration, intent| {
            store.reserve_ordered_gated_consumption(d.id, d.worker, d.lease_ms, declaration, intent)
        },
    )
}

/// Fixed local inbox delivery through a deployment-owned native ordered
/// reservation. The caller supplies exact pins and a private, bound inbox.
#[cfg(target_os = "linux")]
pub fn dispatch_ordered_local_inbox<S: GatedConsumptionCommands>(
    store: &mut S,
    binding: InboxBinding<'_>,
    dispatch: Dispatch<'_, '_>,
    artifacts: &LocalArtifacts,
    deadline: Instant,
    orders: Option<orders::Selection<'_>>,
    reserve: impl FnOnce(
        &mut S,
        &Dispatch<'_, '_>,
        &ProtectedAdmission,
        &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>, S::Error>,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    if store.deployment() != binding.deployment || dispatch.writes != binding.writes {
        return Err(DispatchError::InvalidIntent(Error(
            "LOCAL_INBOX_BINDING_MISMATCH",
        )));
    }
    let scope = binding.scope.digest();
    let (writer, recovery) = if let Some(orders) = orders {
        (
            InboxWriter::open_orders(binding.path, &scope, binding.writes.clone(), orders),
            InboxRecovery::open_orders(binding.path, &scope, binding.writes.clone(), orders),
        )
    } else {
        (
            InboxWriter::open(binding.path, &scope, binding.writes.clone()),
            binding.reader(),
        )
    };
    let mut destination = VerifiedInbox {
        writer: writer.map_err(DispatchError::InvalidIntent)?,
        recovery: recovery.map_err(DispatchError::InvalidIntent)?,
        observed: None,
        orders: None,
    };
    protected_consumption::dispatch_with_reservation(
        store,
        &mut destination,
        dispatch,
        |destination, selection| {
            let limit = flow_model::native_task::STOCK_ORDERS_SNAPSHOT_LIMIT;
            if selection.scope() != binding.scope {
                return false;
            }
            let Some(orders) = orders else {
                // The plain inbox applies every member of a declared group
                // atomically; each exact local landing must verify first.
                return local_inputs_available(selection, artifacts, limit, deadline);
            };
            let [batch] = selection.batches() else {
                return false;
            };
            let [input] = batch.batch.materializations.as_slice() else {
                return false;
            };
            if input.artifact.s3_object().is_some() {
                return false;
            }
            let pins = orders.pins;
            if batch.batch.capture.schema != pins.source_schema || batch.reader != pins.reader {
                return false;
            }
            let mut bytes = Vec::new();
            if artifacts
                .copy_verified(&input.artifact, &mut bytes, limit, deadline)
                .is_err()
            {
                return false;
            }
            destination.orders = orders_landing::normalize(&bytes, pins);
            destination.orders.as_ref().is_some_and(|batch| {
                orders.target != orders::Target::Merge || batch.rows.len() == 1
            })
        },
        reserve,
    )
}

/// A deployment-configured destination that writes the exact verified bytes
/// of each selected local landing. `prepare_landings` receives them in
/// selection order before reservation and must not act on the destination.
pub trait LandingDestination: ProtectedDestination {
    fn prepare_landings(&mut self, landings: Vec<(String, Vec<u8>)>) -> bool;
}

/// Strict ordered delivery of exact local landings to a caller-supplied
/// destination (for example a remote database with its own receipt
/// transaction). The native reservation and dispatch gate are unchanged:
/// only a fresh grant permits the one destination call, and ambiguity
/// permits at most one original-operation lookup, never a second apply.
pub fn dispatch_ordered_local_landing<S: GatedConsumptionCommands, D: LandingDestination>(
    store: &mut S,
    destination: &mut D,
    scope: &ConsumptionScope,
    dispatch: Dispatch<'_, '_>,
    artifacts: &LocalArtifacts,
    deadline: Instant,
    reserve: impl FnOnce(
        &mut S,
        &Dispatch<'_, '_>,
        &ProtectedAdmission,
        &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>, S::Error>,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    if store.deployment().namespace != scope.namespace()
        || dispatch.writes.namespace().as_str() != scope.namespace()
    {
        return Err(DispatchError::InvalidIntent(Error(
            "LOCAL_LANDING_BINDING_MISMATCH",
        )));
    }
    protected_consumption::dispatch_with_reservation(
        store,
        destination,
        dispatch,
        |destination, selection| {
            let limit = flow_model::native_task::STOCK_ORDERS_SNAPSHOT_LIMIT;
            if selection.scope() != scope {
                return false;
            }
            let mut landings = Vec::new();
            for input in selection
                .batches()
                .iter()
                .flat_map(|batch| &batch.batch.materializations)
            {
                let mut bytes = Vec::new();
                if input.artifact.s3_object().is_some()
                    || artifacts
                        .copy_verified(&input.artifact, &mut bytes, limit, deadline)
                        .is_err()
                {
                    return false;
                }
                landings.push((input.id.clone(), bytes));
            }
            !landings.is_empty() && destination.prepare_landings(landings)
        },
        reserve,
    )
}

/// Every selected exact input is a verified local landing within the limit.
fn local_inputs_available(
    selection: &CaptureSelection,
    artifacts: &LocalArtifacts,
    limit: u64,
    deadline: Instant,
) -> bool {
    let mut inputs = selection
        .batches()
        .iter()
        .flat_map(|batch| &batch.batch.materializations)
        .peekable();
    inputs.peek().is_some()
        && inputs.all(|input| {
            input.artifact.s3_object().is_none()
                && artifacts
                    .copy_verified(&input.artifact, io::sink(), limit, deadline)
                    .is_ok()
        })
}

/// Configuration comes from the deployment, not from the invocation, task
/// body or recovered database fields. Provision the inbox before use and
/// never replace it under the same destination incarnation.
pub struct InboxBinding<'a> {
    pub deployment: &'a Deployment,
    pub path: &'a Path,
    pub scope: &'a ConsumptionScope,
    pub writes: &'a WriteSet,
}

/// One planned protected delivery. The caller retains the exact trusted
/// preimage (including reader policy) for recovery by invocation ID.
pub struct InboxDelivery<'a> {
    binding: InboxBinding<'a>,
    id: InvocationId,
    exact: ExactCaptureRequest,
    operation: String,
    ordered: bool,
}

impl<'a> InboxDelivery<'a> {
    pub fn submit(
        store: &mut SqliteTaskStore,
        binding: InboxBinding<'a>,
        id: InvocationId,
        definition: String,
        exact: &ExactCaptureRequest,
    ) -> Result<Self, CommandError> {
        let operation = binding.operation(store, exact)?;
        store.submit_planned_gated_consumption(
            id.clone(),
            definition,
            &[],
            &exact.as_request(),
            &operation,
            binding.writes,
        )?;
        Ok(Self {
            binding,
            id,
            exact: exact.clone(),
            operation,
            ordered: false,
        })
    }

    pub fn submit_ordered(
        store: &mut SqliteTaskStore,
        binding: InboxBinding<'a>,
        id: InvocationId,
        definition: String,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
    ) -> Result<Self, CommandError> {
        let operation = binding.operation(store, exact)?;
        store.submit_ordered_gated_consumption(
            id.clone(),
            definition,
            binding.scope,
            exact,
            boundary,
            binding.writes,
        )?;
        Ok(Self {
            binding,
            id,
            exact: exact.clone(),
            operation,
            ordered: true,
        })
    }

    /// Declare one exact contiguous group in source order on a scope bound to
    /// the `AtomicGroupInSourceOrder` contract. The inbox applies every member
    /// in one destination transaction under the shared group operation.
    pub fn submit_grouped_ordered(
        store: &mut SqliteTaskStore,
        binding: InboxBinding<'a>,
        id: InvocationId,
        definition: String,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
    ) -> Result<Self, CommandError> {
        let operation = binding.group_operation(store, exact)?;
        let intent = store.submit_grouped_ordered_gated_consumption(OrderedCaptureLoad {
            id: &id,
            definition: &definition,
            scope: binding.scope,
            exact,
            boundary,
            writes: binding.writes,
        })?;
        if intent.operation() != operation {
            return Err(Rejection::Conflict.into());
        }
        Ok(Self {
            binding,
            id,
            exact: exact.clone(),
            operation,
            ordered: true,
        })
    }

    /// Recover by exact ID; never reselect pending work after possible dispatch.
    pub fn recover(
        store: &SqliteTaskStore,
        binding: InboxBinding<'a>,
        id: &InvocationId,
        exact: &ExactCaptureRequest,
    ) -> Result<Option<Self>, CommandError> {
        let operation = binding.operation(store, exact)?;
        let Some(retained) = store.recover_planned_gated_consumption(
            id,
            &operation,
            &binding.scope.digest(),
            binding.writes,
        )?
        else {
            return Ok(None);
        };
        if &retained != exact {
            return Err(Rejection::Conflict.into());
        }
        Ok(Some(Self {
            binding,
            id: id.clone(),
            exact: retained,
            operation,
            ordered: false,
        }))
    }

    /// Recover the exact ordered delivery from one native read snapshot. No
    /// inbox/CAS access, submission, reservation or dispatch occurs here.
    pub fn recover_ordered(
        store: &SqliteTaskStore,
        binding: InboxBinding<'a>,
        id: &InvocationId,
        definition: &str,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        first: InitialBoundary<'_>,
    ) -> Result<Option<Self>, CommandError> {
        let operation = binding.operation(store, exact)?;
        if !store.matches_ordered_gated_consumption(
            binding.deployment,
            id,
            definition,
            binding.scope,
            exact,
            boundary,
            first,
            binding.writes,
        )? {
            return Ok(None);
        }
        Ok(Some(Self {
            binding,
            id: id.clone(),
            exact: exact.clone(),
            operation,
            ordered: true,
        }))
    }

    pub fn run(
        &self,
        store: &mut SqliteTaskStore,
        worker: &str,
        lease_ms: u32,
        artifacts: &LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<DispatchResult, DispatchError<CommandError>> {
        self.binding
            .check_store(store)
            .map_err(DispatchError::Preflight)?;
        let scope = self.binding.scope.digest();
        let writer = InboxWriter::open(self.binding.path, &scope, self.binding.writes.clone())
            .map_err(DispatchError::InvalidIntent)?;
        let recovery = self
            .binding
            .reader()
            .map_err(DispatchError::InvalidIntent)?;
        let mut destination = VerifiedInbox {
            writer,
            recovery,
            observed: None,
            orders: None,
        };
        let request = self.exact.as_request();
        let dispatch = Dispatch {
            id: &self.id,
            worker,
            lease_ms,
            request: &request,
            operation: &self.operation,
            writes: self.binding.writes,
        };
        let available = |selection: &CaptureSelection| {
            local_inputs_available(selection, artifacts, byte_limit, deadline)
        };
        if self.ordered {
            dispatch_ordered_sqlite(store, &mut destination, dispatch, available)
        } else {
            protected_consumption::dispatch_gated(store, &mut destination, dispatch, available)
        }
    }

    /// Resolve the exact accepted invocation from native metadata only. A
    /// different invocation's confirmation of the same input is not replay.
    pub fn accepted(&self, store: &SqliteTaskStore) -> Result<Option<Receipt>, CommandError> {
        self.binding.check_store(store)?;
        let request = self.exact.as_request();
        let Some(inputs) = request.exact_inputs else {
            return Err(CommandError::Format);
        };
        // A group is consumed by one confirmation or not at all.
        let mut commits = Vec::with_capacity(inputs.len());
        for input in inputs {
            commits.push(store.consumed_input(self.binding.scope, input)?);
        }
        let Some(Some(commit)) = commits.first().cloned() else {
            if commits.iter().any(Option::is_some) {
                return Err(Rejection::Conflict.into());
            }
            return Ok(None);
        };
        if commits.iter().any(|other| other.as_ref() != Some(&commit)) {
            return Err(Rejection::Conflict.into());
        }
        let receipt = store.lookup(&commit)?.ok_or(CommandError::Format)?;
        if receipt.completion.status != OutcomeStatus::Succeeded {
            return Err(CommandError::Format);
        }
        if receipt.completion.fence.invocation != self.id {
            return Err(Rejection::Conflict.into());
        }
        Ok(Some(receipt))
    }

    /// Observe an unresolved prior attempt without reapplying or releasing.
    pub fn observe_hold(&self, store: &SqliteTaskStore) -> Result<HeldLookup, CommandError> {
        self.binding.check_store(store)?;
        let mut reader = self.binding.reader().map_err(CommandError::Selection)?;
        protected_consumption::lookup_held(store, &mut reader, &self.id)
    }
}

impl InboxBinding<'_> {
    fn check_store(&self, store: &SqliteTaskStore) -> Result<(), CommandError> {
        if store.deployment() != self.deployment
            || self.writes.namespace().as_str() != self.deployment.namespace
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    fn group_operation(
        &self,
        store: &SqliteTaskStore,
        exact: &ExactCaptureRequest,
    ) -> Result<String, CommandError> {
        self.check_scope(store, exact)?;
        let Some(inputs) = exact.as_request().exact_inputs else {
            return Err(Rejection::Invalid.into());
        };
        atomic_group_operation(self.scope, inputs).ok_or(Rejection::Invalid.into())
    }

    fn check_scope(
        &self,
        store: &SqliteTaskStore,
        exact: &ExactCaptureRequest,
    ) -> Result<(), CommandError> {
        self.check_store(store)?;
        let request = exact.as_request();
        let scope = ConsumptionScope::new(
            &self.deployment.namespace,
            request.consumer,
            request.target,
            request.target_incarnation,
            request.generation,
        )
        .map_err(CommandError::Selection)?;
        if &scope != self.scope {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    fn operation(
        &self,
        store: &SqliteTaskStore,
        exact: &ExactCaptureRequest,
    ) -> Result<String, CommandError> {
        self.check_store(store)?;
        let request = exact.as_request();
        let scope = ConsumptionScope::new(
            &self.deployment.namespace,
            request.consumer,
            request.target,
            request.target_incarnation,
            request.generation,
        )
        .map_err(CommandError::Selection)?;
        if &scope != self.scope {
            return Err(Rejection::Conflict.into());
        }
        let Some([id]) = request.exact_inputs else {
            return Err(Rejection::Invalid.into());
        };
        // Stable per-input logical operation; a different window/page cannot
        // create permission to redeliver the same application.
        scope
            .application_digest(id)
            .map_err(CommandError::Selection)
    }

    fn reader(&self) -> Result<InboxRecovery, Error> {
        InboxRecovery::open(self.path, &self.scope.digest(), self.writes.clone())
    }
}

struct VerifiedInbox {
    writer: InboxWriter,
    recovery: InboxRecovery,
    observed: Option<(ProtectedConsumptionIntent, WriteSet)>,
    orders: Option<orders::Batch>,
}

impl DestinationLookup for VerifiedInbox {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.observed = Some((intent.clone(), writes.clone()));
        self.recovery.lookup_original(intent, writes)
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        let (intent, writes) = self
            .observed
            .as_ref()
            .ok_or(Error("DESTINATION_INBOX_UNCONFIRMED"))?;
        self.recovery
            .verify_exact_delivery(intent, writes, confirmation)
    }
}

impl ProtectedDestination for VerifiedInbox {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.observed = Some((intent.clone(), writes.clone()));
        self.writer
            .apply_bound(intent, selection, writes, self.orders.as_ref())
    }
}
