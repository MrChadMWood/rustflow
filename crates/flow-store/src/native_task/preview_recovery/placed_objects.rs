//! Proof of an installed managed-object graph cut, or of a configured scalar
//! graph cut, and its original admissions.
//!
//! The cut may be retained passively or deliberately activated. Every task
//! has an accepted terminal receipt, was cancelled before its first dispatch,
//! or is queued without any dispatch (epoch zero, no attempt). Live, held,
//! uncertain and waiting-retry work refuses. History may span earlier
//! restore activations; each attempt and worker stays attributed to the
//! recorded incarnation that admitted it.

use super::*;
use flow_core::worker_policy::prebound::check_accepted;
use std::collections::BTreeSet;

pub(super) fn validate(
    conn: &Connection,
    deployment: &Deployment,
    placement: Option<(&preview_placement::Installed, i64)>,
) -> Result<Vec<ArtifactRef>> {
    require(deployment.namespace == NAMESPACE)?;
    // A configured graph without managed objects keeps only scalar results
    // (inline or local bytes); its placement history is the same proof.
    let plan = match ordinary_object::read(conn)? {
        Some(plan) => Some(plan),
        None if placement.is_some() && !predecessors::object_graph(conn)? => None,
        None => return Err(Rejection::Conflict.into()),
    };
    if let Some(plan) = &plan {
        require(
            plan.supports_placement()
                // Recovery verifies bytes by digest and never decodes, so a
                // trusted pickle or packaged custom codec needs no import;
                // resume re-checks the pinned codec origin before decoding.
                && plan.objects.is_valid()
                && placement.is_none_or(|(installed, _)| plan.revision == installed.graph_revision),
        )?;
    }
    if placement.is_none() {
        require(preview_retry::unconfigured_route(conn)?)?;
    }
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
                WHERE a.commit_id <> 'local:' || t.id)
            AND NOT EXISTS (SELECT 1 FROM attempt a JOIN attempt b USING (run, revision, task)
                WHERE b.epoch = a.epoch + 1 AND b.placement_revision < a.placement_revision)",
        [&deployment.incarnation],
        |row| row.get::<_, bool>(0),
    )?)?;
    let (revision, tasks) = read_ordinary_graph(conn, placement.is_some())?;
    let graph_revision = match (&plan, placement) {
        (Some(plan), _) => &plan.revision,
        (None, Some((installed, _))) => &installed.graph_revision,
        (None, None) => return Err(Rejection::Conflict.into()),
    };
    require(!tasks.is_empty() && revision.as_deref() == Some(graph_revision))?;
    if let Some((installed, head)) = placement {
        let names = tasks.iter().map(|task| task.name.clone()).collect();
        validate_admissions(conn, &names, &installed.graph_revision, head)?;
    }
    match &plan {
        Some(plan) => restore::validate_passive_object_history(conn, plan)?,
        None => restore::validate_history(conn)?,
    }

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
                // Opted-in local bytes of a configured scalar result.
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

/// Check every retained policy revision against the workers it approved and
/// the attempts it admitted. A revision approves workers of exactly one
/// recorded incarnation, and later revisions never return to an earlier
/// incarnation. Registration under an old incarnation is history only: the
/// claim path still requires the current deployment.
pub(super) fn validate_admissions(
    conn: &Connection,
    tasks: &BTreeSet<String>,
    graph_revision: &str,
    head: i64,
) -> Result<()> {
    let mut snapshots =
        conn.prepare("SELECT revision, snapshot FROM placement_policy ORDER BY revision")?;
    let mut snapshots = snapshots.query([])?;
    let mut attempts = conn.prepare(
        "SELECT i.definition, i.placement, a.worker, w.logical_id
         FROM attempt a JOIN invocation i USING (run, revision, task)
         JOIN worker w ON w.incarnation = a.worker WHERE a.placement_revision = ?1",
    )?;
    let mut registration = conn.prepare(
        "SELECT w.logical_id, h.sequence FROM worker w
         JOIN deployment_history h ON h.incarnation = w.deployment WHERE w.incarnation = ?1",
    )?;
    let mut previous = 0_i64;
    let mut sequence = 0_i64;
    let mut approved_workers = BTreeSet::new();
    while let Some(row) = snapshots.next()? {
        let revision: i64 = row.get(0)?;
        let bytes: Vec<u8> = row.get(1)?;
        let policy: PolicySnapshot =
            serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
        require(
            previous.checked_add(1) == Some(revision)
                && &policy.tasks == tasks
                && policy.encode_for_activation()? == bytes,
        )?;
        policy.verify_offline_definitions(graph_revision)?;
        previous = revision;
        let mut admitted_under = None;
        for (worker, facts) in policy.workers {
            let (slot, registered): (String, i64) = registration
                .query_row([&worker], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()?
                .ok_or(CommandError::Format)?;
            require(
                valid_key(&slot)
                    && slot == facts.slot
                    && *admitted_under.get_or_insert(registered) == registered
                    && approved_workers.insert(worker),
            )?;
        }
        if let Some(registered) = admitted_under {
            require(registered >= sequence)?;
            sequence = registered;
        }
        let mut claims = attempts.query([revision])?;
        while let Some(claim) = claims.next()? {
            let definition: String = claim.get(0)?;
            let binding: Vec<u8> = claim.get(1)?;
            let worker: String = claim.get(2)?;
            let slot: String = claim.get(3)?;
            // Use the admission revision, not today's eligible cohort.
            require(check_accepted(&bytes, Some(&binding), &definition, &worker, &slot).is_ok())?;
        }
    }
    require(previous == head)
}
