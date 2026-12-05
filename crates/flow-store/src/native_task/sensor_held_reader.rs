//! Narrow, read-only native entry for the separately built format-77 proof.
use super::*;
use flow_model::{
    check::CheckSubject,
    native_consumption::{ProtectedConsumptionIntent, protected_admission},
    native_selection::ExactCaptureRequest,
    protected_admission::WriteSet,
    result_bundle::CheckSlot,
};
use serde::{Deserialize, Serialize};

/// The exact slot and evaluation from the owner's original checked admission.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SensorPassPin {
    pub slot: CheckSlot,
    pub evaluation_commit: String,
}

/// Exact owner-selected native operands; equality is not peer authentication.
pub struct SensorHeldPin<'a> {
    pub deployment: &'a Deployment,
    pub invocation: &'a Invocation,
    pub recipe: &'a ExactCaptureRequest,
    pub intent: &'a ProtectedConsumptionIntent,
    pub writes: &'a WriteSet,
    pub attempt: &'a str,
    pub epoch: i64,
    pub hold_generation: i64,
    pub required_pass: Option<&'a SensorPassPin>,
}

/// Match the original authorized gated hold on one active incarnation.
/// Neither the SQLite handle nor any native write API escapes this function.
pub fn check_sensor_held_pin(path: &Path, pin: &SensorHeldPin<'_>) -> Result<()> {
    let conn = connect_with_access(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let store = SqliteTaskStore::load_existing_schema(conn, NativeSchema::SensorFixture)?;
    let tx = store.conn.unchecked_transaction()?;
    require_active(&tx, pin.deployment)?;
    let namespace = &pin.deployment.namespace;
    let id = &pin.invocation.id;
    require(pin.invocation.is_valid())?;
    let saved = read_invocation(&tx, id)?.ok_or(Rejection::Stale)?;
    let held = consumption::read_held(&tx, id, namespace)?.ok_or(Rejection::Stale)?;
    let summary = held.hold.summary;
    if saved.invocation != *pin.invocation
        || held.intent != *pin.intent
        || held.hold.writes != *pin.writes
        || summary.invocation != *id
        || summary.attempt != pin.attempt
        || summary.epoch != pin.epoch
        || summary.generation != pin.hold_generation
    {
        return Err(Rejection::Conflict.into());
    }
    // An activated restore can retain a hold from an earlier incarnation.
    // That is inspectable history, not authority for this local entry.
    let (fence, _) = once_provenance::read_attempt(&tx, namespace, &summary.attempt)?;
    if fence.deployment != *pin.deployment || fence.invocation != *id || fence.epoch != pin.epoch {
        return Err(Rejection::Stale.into());
    }
    let recipe = consumption::recover_planned_gated_recipe(
        &tx,
        pin.deployment,
        id,
        pin.intent.operation(),
        &pin.intent.scope_digest(),
        pin.writes,
    )?;
    if recipe.as_ref() != Some(pin.recipe) {
        return Err(Rejection::Conflict.into());
    }
    verify_check(&tx, pin)?;
    tx.commit()?;
    Ok(())
}

fn verify_check(tx: &Connection, pin: &SensorHeldPin<'_>) -> Result<()> {
    use trigger::sensor_request::{Load, read_committed_request};
    let id = &pin.invocation.id;
    let namespace = &pin.deployment.namespace;
    let attachment = tx
        .query_row(
            "SELECT contract, subject_commit, materialization, result_id, evaluation_commit
             FROM sensor_root_check WHERE (run, revision, task) = (?1, ?2, ?3)",
            params![id.run, id.revision, id.task],
            |r| {
                Ok(SensorPassPin {
                    slot: CheckSlot {
                        contract: r.get(0)?,
                        subject_commit: r.get(1)?,
                        subject: CheckSubject {
                            materialization_id: r.get(2)?,
                            result_id: r.get(3)?,
                        },
                    },
                    evaluation_commit: r.get(4)?,
                })
            },
        )
        .optional()?;
    if attachment.as_ref() != pin.required_pass {
        return Err(Rejection::Conflict.into());
    }
    // Even if the retained row were unavailable and the owner supplied no
    // pin, a checked request must never fall back to the unchecked policy.
    let committed = read_committed_request(tx, pin.invocation, pin.deployment)?;
    let selection = checkpoint::plan_capture_inputs(tx, namespace, &pin.recipe.as_request())?;
    let admission = protected_admission(&selection, pin.intent.operation(), pin.writes.clone())
        .map_err(CommandError::Selection)?;
    let load = Load {
        deployment: pin.deployment,
        trigger: &committed.trigger,
        occurrence: &committed.occurrence,
        recipe: pin.recipe,
        intent: pin.intent,
        admission: &admission,
        required_check: pin.required_pass.map(|pass| &pass.slot),
    };
    if load.request_key(&committed.cut)? != committed.key {
        return Err(Rejection::Conflict.into());
    }
    if let Some(pass) = pin.required_pass {
        materialization::version_check_gate::require_capture_pass(
            tx,
            pin.deployment,
            &selection,
            &pass.slot,
            &pass.evaluation_commit,
        )?;
    }
    Ok(())
}
