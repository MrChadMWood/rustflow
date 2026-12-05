//! Format-77-only admission of one fenced sensor request through the existing
//! planned gated consumption route. Admission is not reservation or dispatch.

use super::{super::dispatch, version_check::ExactPass, *};
use crate::native_task::{InvocationId, checkpoint, placement::CompletionPin, write_scope};
use flow_model::{
    native_consumption::{ProtectedConsumptionIntent, protected_admission},
    native_selection::ExactCaptureRequest,
    native_task::trigger_run_id,
    protected_admission::ProtectedAdmission,
    result_bundle::CheckSlot,
};

pub(in crate::native_task::trigger) const PREFIX: &str = "sensor-gated-v1:";

pub(in crate::native_task::trigger) fn reserves(request: &super::super::TriggerRequest) -> bool {
    request.key.starts_with(PREFIX)
}

/// Provisioned by the exclusive owner, not the evaluator. Its commitment in
/// the already-supported request key pins even operands not in the catalog
/// cut (such as the full write set and an equal-selection alternate recipe).
/// A commitment alone does not authenticate a provision or accept a request.
#[derive(Clone, Copy)]
pub(in crate::native_task::trigger) struct Load<'a> {
    pub deployment: &'a Deployment,
    pub trigger: &'a str,
    pub occurrence: &'a str,
    pub recipe: &'a ExactCaptureRequest,
    pub intent: &'a ProtectedConsumptionIntent,
    pub admission: &'a ProtectedAdmission,
    pub required_check: Option<&'a CheckSlot>,
}

impl Load<'_> {
    pub fn request_key(&self, cut: &str) -> Result<String> {
        let mut operands = serde_json::to_vec(&(
            &self.deployment.namespace,
            &self.deployment.incarnation,
            self.trigger,
            self.occurrence,
            cut,
            self.recipe.canonical_json(),
            self.intent.canonical_json(),
            self.admission.binding_pin(),
            self.admission.writes().namespace().as_str(),
            write_scope::keys(self.admission.writes()),
        ))
        .map_err(|_| Rejection::Invalid)?;
        if let Some(slot) = self.required_check {
            // A checked owner offer has a distinct commitment. The unchecked
            // admission path cannot acknowledge that same accepted request.
            operands.extend_from_slice(b"\0rustflow/sensor-required-check/v1\0");
            serde_json::to_writer(&mut operands, slot).map_err(|_| Rejection::Invalid)?;
        }
        Ok(format!("{PREFIX}{}", blob_digest(&operands)))
    }

    /// Bind the accepted request, catalog root, recipe and native declaration
    /// in one writer, then acknowledge *admission*, not delivery to the target.
    pub fn admit(&self, store: &mut SqliteTaskStore, key: &str) -> Result<InvocationId> {
        self.admit_with_check(store, key, None)
    }

    pub fn admit_with_check(
        &self,
        store: &mut SqliteTaskStore,
        key: &str,
        evaluation_commit: Option<&str>,
    ) -> Result<InvocationId> {
        require(matches!(store.schema, NativeSchema::SensorFixture))?;
        require(key.starts_with(PREFIX) && flow_model::native_task::valid_key(key))?;
        store.write(|tx, deployment| {
            if deployment != self.deployment {
                return Err(Rejection::Conflict.into());
            }
            let evaluation = require_sensor_acceptance(tx, self.trigger, self.occurrence)?;
            let request = evaluation
                .requests
                .iter()
                .find(|request| request.key == key)
                .ok_or(Rejection::Stale)?;
            let pin = request.catalog_cut()?.ok_or(Rejection::Invalid)?;
            if key != self.request_key(pin)? {
                return Err(Rejection::Conflict.into());
            }
            let cut = catalog::read_cut(tx, pin)?.ok_or(Rejection::Stale)?;
            let id = trigger_run_id(&deployment.namespace, self.trigger, key)
                .ok_or(Rejection::Invalid)?;
            let (root, placement) = catalog::catalog_root(&cut, &id)?;
            let selection = checkpoint::plan_capture_inputs(
                tx,
                &deployment.namespace,
                &self.recipe.as_request(),
            )?;
            let intent =
                ProtectedConsumptionIntent::for_selection(&selection, self.intent.operation())
                    .map_err(CommandError::Selection)?;
            let admission = protected_admission(
                &selection,
                intent.operation(),
                self.admission.writes().clone(),
            )
            .map_err(CommandError::Selection)?;
            if intent.inputs().len() != 1
                || &intent != self.intent
                || &admission != self.admission
                || root.inputs != selection.digest()
                || root.output_contract != intent.contract_digest()
            {
                return Err(Rejection::Conflict.into());
            }
            // Check before creating the root, so no claim path can reach it
            // on a missing PASS. The exact capture comes from native history,
            // not from the check offer or from whichever artifact is latest.
            let pass = match (self.required_check, evaluation_commit) {
                (None, None) => None,
                (Some(slot), Some(commit)) => {
                    Some(ExactPass::verify(tx, deployment, &selection, slot, commit)?)
                }
                _ => return Err(Rejection::Conflict.into()),
            };
            let binding =
                dispatch::read_binding(tx, self.trigger, key)?.ok_or(CommandError::Format)?;
            if binding.payload != request.payload {
                return Err(CommandError::Format);
            }
            let fresh = match binding.run_id {
                None if binding.pending => {
                    dispatch::insert_run(tx, &id, self.trigger, key)?;
                    true
                }
                Some(saved) if !binding.pending && saved == id => {
                    // Never fix up a missing declaration during replay.
                    catalog::check_planned(tx, &root, &placement)?;
                    false
                }
                _ => return Err(Rejection::Conflict.into()),
            };
            SqliteTaskStore::prepare_sensor_root_submission(
                &root,
                &placement,
                admission.writes(),
                CompletionPin::ProtectedConsumption {
                    binding: &admission.binding_pin(),
                    contract: &root.output_contract,
                    intent: &intent.canonical_json(),
                    gated_dispatch: true,
                    gated_recipe: Some(&self.recipe.canonical_json()),
                },
            )?(tx, deployment)?;
            if let Some(pass) = pass {
                pass.retain(tx, &root.id, fresh)?;
            }
            if fresh && dispatch::mark_delivered(tx, self.trigger, key)? != 1 {
                return Err(CommandError::Format);
            }
            Ok(root.id)
        })
    }
}
