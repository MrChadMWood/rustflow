//! Fault injection at the runtime/native acknowledgement boundary.
use flow_model::{
    Error,
    native_consumption::*,
    native_non_start::{NonStartEligibilityRequest, NonStartReplacementCommands},
    native_repeat::{DeliberateRepeatRequest, DeliberateRepeatReservation},
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::*,
    protected_admission::{ProtectedAdmission, WriteSet},
};
use flow_runtime::protected_consumption::{
    DestinationLookup, Dispatch, DispatchError, DispatchResult, ProtectedDestination,
    dispatch_deliberate_repeat, dispatch_non_start_replacement,
};

pub fn check_repeat_ack_loss<'a, 'selection: 'a, S: DeliberateRepeatReservation>(
    store: S,
    decision: &DeliberateRepeatRequest,
    args: impl Fn() -> Dispatch<'a, 'selection>,
    lose_claim: bool,
) -> S {
    check_ack_loss(
        store,
        lose_claim,
        |fault, destination| {
            dispatch_deliberate_repeat(fault, destination, decision, args(), |_| true)
        },
        |store, destination| {
            dispatch_deliberate_repeat(store, destination, decision, args(), |_| true)
        },
    )
}

/// Discard one real committed acknowledgement, then prove the consumed
/// decision is not a second reservation. Any destination call fails the test.
pub fn check_replacement_ack_loss<'a, 'selection: 'a, S: NonStartReplacementCommands>(
    store: S,
    decision: &NonStartEligibilityRequest,
    args: impl Fn() -> Dispatch<'a, 'selection>,
    lose_claim: bool,
) -> S {
    check_ack_loss(
        store,
        lose_claim,
        |fault, destination| {
            dispatch_non_start_replacement(fault, destination, decision, args(), |_| true)
        },
        |store, destination| {
            dispatch_non_start_replacement(store, destination, decision, args(), |_| true)
        },
    )
}

struct ForbiddenDestination;
impl DestinationLookup for ForbiddenDestination {
    fn lookup_original(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        panic!("unexpected lookup")
    }
    fn verify_confirmation(&mut self, _: &ConsumptionConfirmation) -> Result<(), Error> {
        panic!("unexpected verification")
    }
}
impl ProtectedDestination for ForbiddenDestination {
    fn apply_once(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &CaptureSelection,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        panic!("unexpected destination delivery")
    }
}

fn check_ack_loss<S: GatedConsumptionCommands>(
    store: S,
    lose_claim: bool,
    first: impl FnOnce(
        &mut GateFault<S>,
        &mut ForbiddenDestination,
    ) -> Result<DispatchResult, DispatchError<S::Error>>,
    replay: impl FnOnce(
        &mut S,
        &mut ForbiddenDestination,
    ) -> Result<DispatchResult, DispatchError<S::Error>>,
) -> S {
    let mut fault: GateFault<S> = GateFault {
        store,
        lose_replacement_ack: lose_claim,
        authorize: if lose_claim {
            |_, _| panic!("unexpected authorization after lost reservation response")
        } else {
            |store, fence| {
                assert!(store.authorize_gated_dispatch(fence)?);
                Err(Rejection::Stale.into())
            }
        },
    };
    let result = first(&mut fault, &mut ForbiddenDestination);
    if lose_claim {
        assert!(matches!(result, Err(DispatchError::Claim(_))));
    } else {
        assert!(matches!(result, Err(DispatchError::Authorization(_))));
    }
    let mut store = fault.store;
    assert_eq!(
        replay(&mut store, &mut ForbiddenDestination).unwrap(),
        DispatchResult::NotAdmitted
    );
    store
}

pub struct GateFault<S: TaskCommands> {
    pub store: S,
    pub authorize: fn(&mut S, &Fence) -> Result<bool, <S as TaskCommands>::Error>,
    pub lose_replacement_ack: bool,
}

impl<S: NonStartReplacementCommands> NonStartReplacementCommands for GateFault<S> {
    fn reserve_non_start_replacement_exact(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Self::Error> {
        let reservation = self
            .store
            .reserve_non_start_replacement_exact(request, worker, lease, intent, writes)?;
        if self.lose_replacement_ack {
            assert!(
                reservation.is_some(),
                "fixture must commit before losing the response"
            );
            return Err(Rejection::Stale.into());
        }
        Ok(reservation)
    }
}

impl<S: DeliberateRepeatReservation> DeliberateRepeatReservation for GateFault<S> {
    fn reserve_deliberate_repeat_exact(
        &mut self,
        decision: &DeliberateRepeatRequest,
        worker: &str,
        lease: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Self::Error> {
        let reservation = self
            .store
            .reserve_deliberate_repeat_exact(decision, worker, lease, intent, writes)?;
        if self.lose_replacement_ack {
            assert!(
                reservation.is_some(),
                "fixture must commit before losing the response"
            );
            return Err(Rejection::Stale.into());
        }
        Ok(reservation)
    }
}

impl<S: TaskCommands> TaskCommands for GateFault<S> {
    type Error = S::Error;
    fn deployment(&self) -> &Deployment {
        self.store.deployment()
    }
    fn register_worker(&mut self, _: &str) -> Result<String, Self::Error> {
        unreachable!()
    }
    fn submit(&mut self, _: &Invocation) -> Result<(), Self::Error> {
        unreachable!()
    }
    fn ready(&self, _: Option<&InvocationId>, _: u32) -> Result<ReadyPage, Self::Error> {
        unreachable!()
    }
    fn expired(&self, _: u32) -> Result<Vec<InvocationId>, Self::Error> {
        unreachable!()
    }
    fn claim(
        &mut self,
        _: &InvocationId,
        _: &str,
        _: u32,
    ) -> Result<Option<Admission>, Self::Error> {
        unreachable!()
    }
    fn renew(&mut self, _: &Fence, _: u32) -> Result<i64, Self::Error> {
        unreachable!()
    }
    fn recover_expired(&mut self, _: &InvocationId) -> Result<Recovery, Self::Error> {
        unreachable!()
    }
    fn cancel(&mut self, _: &InvocationId) -> Result<Cancellation, Self::Error> {
        unreachable!()
    }
    fn complete(&mut self, _: &Completion) -> Result<Receipt, Self::Error> {
        unreachable!()
    }
    fn lookup(&self, _: &str) -> Result<Option<Receipt>, Self::Error> {
        unreachable!()
    }
}

impl<S: GatedConsumptionCommands> ProtectedConsumptionCommands for GateFault<S> {
    fn plan_protected_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<CaptureSelection, Self::Error> {
        self.store.plan_protected_inputs(request)
    }
    fn claim_consumption(
        &mut self,
        _: &InvocationId,
        _: &str,
        _: u32,
        _: &ProtectedAdmission,
        _: &ProtectedConsumptionIntent,
    ) -> Result<Option<Admission>, Self::Error> {
        unreachable!()
    }
    fn confirm_consumption(
        &mut self,
        _: &Completion,
        _: &CaptureSelectionRequest<'_>,
        _: &DestinationEvidence<'_>,
        _: impl FnOnce(&ConsumptionConfirmation) -> Result<(), Error>,
    ) -> Result<Receipt, Self::Error> {
        unreachable!("authorization loss must prevent acceptance")
    }
}

impl<S: GatedConsumptionCommands> GatedConsumptionCommands for GateFault<S> {
    fn reserve_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>, Self::Error> {
        self.store
            .reserve_gated_consumption(id, worker, lease, admission, intent)
    }
    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Self::Error> {
        (self.authorize)(&mut self.store, fence)
    }
}
