//! Proof of a stock local-CAS or configured-S3 JSON cut. The cut may be
//! retained passively or deliberately activated; queued work has never been
//! dispatched and runs only under a fresh incarnation.

use super::*;

pub(super) fn validate_settled(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<BTreeMap<String, ArtifactRef>, Error> {
    let plan = match ordinary_object::read(tx, deployment)? {
        Some(plan) if plan.local_cas() || plan.configured_s3() => plan,
        _ => return Err(Error::UnsupportedFormat),
    };
    if has_link(tx)? {
        return Err(Error::UnsupportedFormat);
    }
    validate(
        tx.query_one(include_str!("../recovery.sql"), &[&false, &false])?
            .try_get(0)?
            && tx
                .query_one(include_str!("managed_json.sql"), &[&deployment.incarnation])?
                .try_get(0)?,
    )?;
    restore::validate_task_history(tx, deployment)?;
    // The preview projection validates the closed graph, the canonical
    // bundles and the fixed retry's exact stored timing and successor epoch.
    let tasks = read_tasks_with_objects(tx, deployment, None, Some(&plan))?;
    validate(!tasks.is_empty())?;
    let mut references = BTreeMap::new();
    for task in tasks {
        match task.state {
            TaskState::ObjectSucceeded { bundle, .. } => {
                // The retained plan fixes where every accepted object lives.
                let reference = if plan.configured_s3() {
                    bundle::s3_return(&bundle)
                } else {
                    bundle::local_return(&bundle)
                }
                .ok_or(Error::Invariant)?;
                remember(&mut references, reference.clone())?;
            }
            TaskState::Succeeded { bundle, .. } => {
                // Opted-in local bytes of a scalar result.
                if let Some(reference) = preview_artifact(&bundle) {
                    remember(&mut references, reference.clone())?;
                }
            }
            TaskState::Failed { .. }
            | TaskState::ObjectFailed { .. }
            | TaskState::Cancelled
            | TaskState::Queued => {}
            _ => return Err(Rejection::Conflict.into()),
        }
    }
    Ok(references)
}
