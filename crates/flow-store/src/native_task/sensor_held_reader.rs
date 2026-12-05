//! Narrow, read-only native entry for the separately built format-77 proof.
use super::*;
use flow_model::{
    native_consumption::ProtectedConsumptionIntent, native_selection::ExactCaptureRequest,
    protected_admission::WriteSet,
};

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
    tx.commit()?;
    Ok(())
}
