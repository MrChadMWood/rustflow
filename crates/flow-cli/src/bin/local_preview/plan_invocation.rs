//! Common lowering of an ordinary task's native invocation pins.

use super::{
    Error, Result,
    wire::{AuthoredLossPolicy, Task},
};
use flow_model::native_task::{Invocation, InvocationId, LossPolicy};
use flow_store::native_task::local_preview::{RUN, input_bindings_digest};

pub(super) fn lower(task: &Task, revision: &str, contract: &str) -> Result<Invocation> {
    // The full plan revision pins control edges; this pin is only for
    // keyword bindings, with the same encoding for data-only plans.
    Ok(Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.into(),
            task: task.name.clone(),
        },
        definition: revision.into(),
        inputs: input_bindings_digest(&task.inputs).map_err(|_| Error::Contract)?,
        output_contract: contract.into(),
        loss_policy: match task.loss_policy {
            Some(AuthoredLossPolicy::RetrySafe) => LossPolicy::RetrySafe,
            None => LossPolicy::Hold,
        },
    })
}
