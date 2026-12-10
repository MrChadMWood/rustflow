//! Exact sparse ordering pins for an independently authorized merge pair.
use super::{Binding, CONFIG, target_manifest::Association};
use flow_core::capture_order::{
    AcceptancePolicy, AuthorizedOrder, InitialBoundary, Requirement, UnsatisfiedAction,
};
use flow_model::{
    Error,
    native_selection::{CaptureSelection, ExactCaptureRequest},
};
use flow_store::native_task::{
    OrderedCaptureBoundary, SqliteTaskStore, capture_order::CaptureOrderSuffix,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Order {
    first: Pin,
    prior: Option<Pin>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pin {
    revision: i64,
    commit: String,
}

impl Pin {
    fn boundary(&self) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: self.revision,
            commit: &self.commit,
        }
    }
}

impl Order {
    pub(super) fn first(&self) -> InitialBoundary<'_> {
        self.first.boundary()
    }

    pub(super) fn boundary(&self) -> OrderedCaptureBoundary<'_> {
        match &self.prior {
            None => OrderedCaptureBoundary::Initial,
            Some(prior) => OrderedCaptureBoundary::After(CaptureOrderSuffix {
                prior: prior.boundary(),
                first: self.first(),
            }),
        }
    }

    pub(super) fn check_pair(
        &self,
        store: &SqliteTaskStore,
        binding: &Binding,
        association: &Association,
        exact: &ExactCaptureRequest,
        selected: &CaptureSelection,
    ) -> Result<(), Error> {
        let [current] = selected.batches() else {
            return Err(CONFIG);
        };
        if current.batch.capture.revision() != Some(self.first.revision)
            || current.batch.commit != self.first.commit
        {
            return Err(CONFIG);
        }
        match (self.boundary(), association.predecessor(binding)) {
            (OrderedCaptureBoundary::Initial, None) => Ok(()),
            (OrderedCaptureBoundary::After(suffix), Some(original)) => {
                let request = exact.as_request();
                let order = AuthorizedOrder {
                    namespace: &binding.deployment.namespace,
                    scope: binding.intent.scope(),
                    source: request.source,
                    cut: request.cut,
                    policy: request.policy,
                    initial: None,
                    acceptance: AcceptancePolicy::StrictPerBatch,
                    on_unsatisfied: UnsatisfiedAction::WaitForRepair,
                };
                let read = store
                    .read_capture_order_suffix(&order, suffix)
                    .map_err(|_| CONFIG)?;
                let plan = read.plan(&order, exact).map_err(|_| CONFIG)?;
                let [unit] = plan.units.as_slice() else {
                    return Err(CONFIG);
                };
                let Requirement::PriorBatch { batch, .. } = &unit.requirement else {
                    return Err(CONFIG);
                };
                if !batch
                    .materializations
                    .iter()
                    .map(|input| &input.id)
                    .eq(original.intent.inputs())
                {
                    return Err(CONFIG);
                }
                Ok(())
            }
            _ => Err(CONFIG),
        }
    }
}
