//! Fault injection at the runtime/native acknowledgement boundary.
use flow_model::{
    Error,
    native_consumption::*,
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::*,
    protected_admission::ProtectedAdmission,
};

pub struct GateFault<S: TaskCommands> {
    pub store: S,
    pub authorize: fn(&mut S, &Fence) -> Result<bool, <S as TaskCommands>::Error>,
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
