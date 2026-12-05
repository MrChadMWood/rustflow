//! Pure request commitment shared by private v77 admission and held lookup.

use super::{TriggerRequest, catalog};
use crate::native_task::{Deployment, Invocation, Rejection, Result, write_scope};
use flow_model::{
    identity::blob_digest, native_consumption::ProtectedConsumptionIntent,
    native_selection::ExactCaptureRequest, protected_admission::ProtectedAdmission,
    result_bundle::CheckSlot,
};
use rusqlite::Connection;

pub(in crate::native_task::trigger) const PREFIX: &str = "sensor-gated-v1:";

/// Provisioned by the exclusive owner, not the evaluator. Its commitment in
/// the already-supported request key pins even operands not in the catalog
/// cut (such as the full write set and an equal-selection alternate recipe).
/// A commitment alone does not authenticate a provision or accept a request.
#[derive(Clone, Copy)]
pub(in crate::native_task) struct Load<'a> {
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
}

pub(in crate::native_task) struct CommittedRequest {
    pub trigger: String,
    pub occurrence: String,
    pub key: String,
    pub cut: String,
}

/// Recover the single accepted request of this bounded fixture, not current
/// trigger state. The catalog cut must still name the original invocation.
pub(in crate::native_task) fn read_committed_request(
    tx: &Connection,
    root: &Invocation,
    deployment: &Deployment,
) -> Result<CommittedRequest> {
    let mut stmt = tx.prepare(
        "SELECT r.trigger_key, a.evaluation_id, r.request_key, i.payload
         FROM trigger_logical_run r JOIN trigger_request_intent i USING (trigger_key, request_key)
         JOIN trigger_evaluation_request e USING (trigger_key, request_key)
         JOIN sensor_acceptance a USING (trigger_key, evaluation_id)
         WHERE r.run_id = ?1 AND NOT i.pending LIMIT 2",
    )?;
    let mut rows = stmt.query([&root.id.run])?;
    let row = rows.next()?.ok_or(Rejection::Stale)?;
    let trigger: String = row.get(0)?;
    let occurrence = row.get(1)?;
    let request = TriggerRequest {
        key: row.get(2)?,
        payload: row.get(3)?,
    };
    if rows.next()?.is_some()
        || flow_model::native_task::trigger_run_id(&deployment.namespace, &trigger, &request.key)
            .as_deref()
            != Some(&root.id.run)
    {
        return Err(Rejection::Conflict.into());
    }
    let cut = request.catalog_cut()?.ok_or(Rejection::Conflict)?;
    let catalog = catalog::read_cut(tx, cut)?.ok_or(Rejection::Stale)?;
    if catalog.invocation(&root.id.run).as_ref() != Some(root) {
        return Err(Rejection::Conflict.into());
    }
    Ok(CommittedRequest {
        trigger,
        occurrence,
        key: request.key.clone(),
        cut: cut.to_owned(),
    })
}
