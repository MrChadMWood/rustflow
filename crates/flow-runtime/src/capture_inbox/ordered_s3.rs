//! Private Rust embedding for one strict ordered capture delivered from S3.
//! No local destination inbox, installed selector, or recovery dispatch.

use crate::protected_consumption::{
    self, DestinationLookup, Dispatch, DispatchError, DispatchResult, ProtectedDestination,
};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    Error,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, GatedConsumptionCommands,
        ProtectedConsumptionIntent,
    },
    native_selection::{CaptureSelection, ExactCaptureRequest},
    native_task::{Deployment, Fence, InvocationId, Rejection, TaskCommands},
    protected_admission::{ProtectedAdmission, WriteSet},
};
use flow_store::{
    artifact_verification::{S3VersionReader, read_configured_s3_version},
    native_task::OrderedCaptureBoundary,
};
use std::time::Instant;

/// Exact deployment-owned preimage of the retained strict ordered declaration.
/// In `After`, `first` must be the selected batch, not the scope's origin.
pub struct OrderedCaptureBinding<'a> {
    pub deployment: &'a Deployment,
    pub id: &'a InvocationId,
    pub definition: &'a str,
    pub scope: &'a ConsumptionScope,
    pub exact: &'a ExactCaptureRequest,
    pub boundary: OrderedCaptureBoundary<'a>,
    pub first: InitialBoundary<'a>,
    pub writes: &'a WriteSet,
}

/// Bind these ports directly to the trusted native ordered commands (for
/// PostgreSQL, `matches_ordered_gated_consumption` and
/// `reserve_ordered_gated_consumption`). Never supply a cached inspection
/// result or a generic, replay, or replacement claim.
pub struct OrderedCaptureNative<S: TaskCommands> {
    pub matches: NativeMatch<S>,
    pub reserve: NativeReserve<S>,
}

pub type NativeMatch<S> = fn(
    &S,
    &Deployment,
    &InvocationId,
    &str,
    &ConsumptionScope,
    &ExactCaptureRequest,
    OrderedCaptureBoundary<'_>,
    InitialBoundary<'_>,
    &WriteSet,
) -> Result<bool, <S as TaskCommands>::Error>;

pub type NativeReserve<S> = fn(
    &mut S,
    &InvocationId,
    &str,
    u32,
    &ProtectedAdmission,
    &ProtectedConsumptionIntent,
) -> Result<Option<Fence>, <S as TaskCommands>::Error>;

/// Deployment-configured destination for the same scope and complete writes.
/// Must use the supplied bytes, not reopen the reference, and must not hide
/// an ambiguous retry. Lookup and verification remain read-only.
pub trait OrderedS3Destination: DestinationLookup {
    fn apply_verified_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
        verified_bytes: &[u8],
    ) -> Option<ConsumptionConfirmation>;
}

impl OrderedCaptureBinding<'_> {
    /// Native metadata only. No artifact access, reservation, gate, or
    /// destination I/O. A hit (even on a waiting or completed invocation)
    /// cannot be presented as authority to `run`.
    pub fn inspect<S: TaskCommands>(
        &self,
        store: &S,
        matches: NativeMatch<S>,
    ) -> Result<bool, S::Error> {
        if store.deployment() != self.deployment {
            return Err(Rejection::Conflict.into());
        }
        matches(
            store,
            self.deployment,
            self.id,
            self.definition,
            self.scope,
            self.exact,
            match self.boundary {
                OrderedCaptureBoundary::Initial => OrderedCaptureBoundary::Initial,
                OrderedCaptureBoundary::After(edge) => OrderedCaptureBoundary::After(edge),
                OrderedCaptureBoundary::AfterCompletedEmpty { .. }
                | OrderedCaptureBoundary::Dense { .. } => {
                    return Err(Rejection::Invalid.into());
                }
            },
            self.first,
            self.writes,
        )
    }

    /// Recheck the retained declaration independently on every call, then
    /// read once under the caller's artifact budget and deadline. Carry the
    /// same verified bytes through the existing one-reservation lifecycle.
    #[allow(clippy::too_many_arguments)]
    pub fn run<S: GatedConsumptionCommands>(
        &self,
        store: &mut S,
        native: &OrderedCaptureNative<S>,
        worker: &str,
        lease_ms: u32,
        reader: &impl S3VersionReader,
        byte_limit: u64,
        deadline: Instant,
        destination: &mut impl OrderedS3Destination,
    ) -> Result<DispatchResult, DispatchError<S::Error>> {
        if !self
            .inspect(store, native.matches)
            .map_err(DispatchError::Preflight)?
        {
            return Ok(DispatchResult::NotAdmitted);
        }
        let request = self.exact.as_request();
        let Some([input]) = request.exact_inputs else {
            return Err(DispatchError::InvalidIntent(Error(
                "ORDERED_CAPTURE_MISMATCH",
            )));
        };
        let operation = self
            .scope
            .application_digest(input)
            .map_err(DispatchError::InvalidIntent)?;
        let mut prepared = PreparedDestination {
            destination,
            bytes: None,
        };
        protected_consumption::dispatch_with_reservation(
            store,
            &mut prepared,
            Dispatch {
                id: self.id,
                worker,
                lease_ms,
                request: &request,
                operation: &operation,
                writes: self.writes,
            },
            |prepared, selection| {
                let [selected] = selection.batches() else {
                    return false;
                };
                let [materialization] = selected.batch.materializations.as_slice() else {
                    return false;
                };
                if selection.scope() != self.scope
                    || &materialization.id != input
                    || selected.batch.capture.revision() != Some(self.first.revision)
                    || selected.batch.commit != self.first.commit
                {
                    return false;
                }
                prepared.bytes = read_configured_s3_version(
                    reader,
                    &materialization.artifact,
                    byte_limit,
                    deadline,
                )
                .ok();
                prepared.bytes.is_some()
            },
            |store, dispatch, declaration, intent| {
                (native.reserve)(
                    store,
                    dispatch.id,
                    dispatch.worker,
                    dispatch.lease_ms,
                    declaration,
                    intent,
                )
            },
        )
    }
}

struct PreparedDestination<'a, D> {
    destination: &'a mut D,
    bytes: Option<Vec<u8>>,
}

impl<D: OrderedS3Destination> DestinationLookup for PreparedDestination<'_, D> {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.destination.lookup_original(intent, writes)
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        self.destination.verify_confirmation(confirmation)
    }
}

impl<D: OrderedS3Destination> ProtectedDestination for PreparedDestination<'_, D> {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        let bytes = self.bytes.take()?;
        self.destination
            .apply_verified_once(intent, selection, writes, &bytes)
    }
}
