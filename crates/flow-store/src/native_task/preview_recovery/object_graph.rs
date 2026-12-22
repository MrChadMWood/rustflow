//! Proof of an installed managed-object graph cut and its original
//! admissions.
//!
//! The cut may be retained passively or deliberately activated. Every task
//! has an accepted terminal receipt, was cancelled before its first dispatch,
//! or is queued without any dispatch (epoch zero, no attempt). Live, held,
//! uncertain and waiting-retry work refuses. History may span earlier
//! restore activations; each attempt and worker stays attributed to the
//! recorded incarnation that admitted it.

use super::*;

pub(super) fn validate(conn: &Connection, deployment: &Deployment) -> Result<Vec<ArtifactRef>> {
    require(deployment.namespace == NAMESPACE)?;
    let plan = ordinary_object::read(conn)?.ok_or(Rejection::Conflict)?;
    // Recovery verifies bytes by digest and never decodes, so a trusted
    // pickle or packaged custom codec needs no import; resume re-checks the
    // pinned codec origin before decoding.
    require(!plan.linked && plan.objects.is_valid())?;
    require(preview_retry::unconfigured_route(conn)?)?;
    require(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM deployment_history WHERE incarnation = ?1)
            AND NOT EXISTS (SELECT 1 FROM preview_all_done)
            AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
            AND NOT EXISTS (SELECT 1 FROM invocation WHERE deadline_at_ms IS NOT NULL
                OR NOT (state = 'accepted' OR (state IN ('cancelled', 'ready') AND epoch = 0)))
            AND NOT EXISTS (SELECT 1 FROM attempt WHERE deadline <= 0
                OR state NOT IN ('accepted', 'retry_failed') OR named_input IS NOT NULL
                OR NOT EXISTS (SELECT 1 FROM deployment_history h WHERE h.incarnation = attempt.deployment))
            AND NOT EXISTS (SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                WHERE a.commit_id <> 'local:' || t.id)",
        [&deployment.incarnation],
        |row| row.get::<_, bool>(0),
    )?)?;
    let (revision, tasks) = read_unconfigured_graph(conn)?;
    require(!tasks.is_empty() && revision.as_deref() == Some(plan.revision.as_str()))?;
    restore::validate_passive_object_history(conn, &plan)?;

    let mut references = Vec::new();
    for task in tasks {
        match task.state {
            TaskState::ObjectSucceeded { bundle, .. } => {
                // The preview reader verified the codec, artifact namespace and
                // size limit against the canonical accepted result bundle.
                let reference = bundle::artifact_return(&bundle).ok_or(CommandError::Format)?;
                if !references.contains(reference) {
                    references.push(reference.clone());
                }
            }
            TaskState::Succeeded { bundle, .. } => {
                // Opted-in local bytes of a scalar result.
                if let Some(reference) = preview_artifact(&bundle)
                    && !references.contains(reference)
                {
                    references.push(reference.clone());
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
