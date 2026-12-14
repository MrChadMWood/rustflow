//! Passive proof of a terminal installed object graph and its original admissions.

use super::*;
use flow_core::worker_policy::prebound::check_accepted;
use std::collections::BTreeSet;

pub(super) fn validate(
    conn: &Connection,
    deployment: &Deployment,
    installed: &preview_placement::Installed,
    head: i64,
) -> Result<Vec<ArtifactRef>> {
    require(deployment.namespace == NAMESPACE)?;
    let plan = ordinary_object::read(conn)?.ok_or(Rejection::Conflict)?;
    require(
        plan.supports_placement()
            && plan.objects.uses_builtin_codecs()
            && plan.revision == installed.graph_revision,
    )?;
    require(conn.query_row(
        "SELECT (SELECT count(*) FROM deployment_history) = 1
            AND EXISTS (SELECT 1 FROM deployment_history WHERE sequence = 1 AND incarnation = ?1)
            AND NOT EXISTS (SELECT 1 FROM worker WHERE deployment <> ?1)
            AND NOT EXISTS (SELECT 1 FROM invocation
                WHERE NOT (state = 'accepted' OR (state = 'cancelled' AND epoch = 0)))
            AND NOT EXISTS (SELECT 1 FROM attempt WHERE deployment <> ?1 OR deadline <= 0
                OR state NOT IN ('accepted', 'retry_failed') OR named_input IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                WHERE a.commit_id <> 'local:' || t.id)
            AND NOT EXISTS (SELECT 1 FROM attempt a JOIN attempt b USING (run, revision, task)
                WHERE b.epoch = a.epoch + 1 AND b.placement_revision < a.placement_revision)",
        [&deployment.incarnation],
        |row| row.get::<_, bool>(0),
    )?)?;
    let (revision, tasks) = read_ordinary_graph(conn, true)?;
    require(revision.as_deref() == Some(&plan.revision))?;
    let names = tasks.iter().map(|task| task.name.clone()).collect();
    validate_admissions(conn, deployment, &names, &installed.graph_revision, head)?;
    restore::validate_passive_object_history(conn, &plan)?;

    let mut references = Vec::new();
    for task in tasks {
        if let TaskState::ObjectSucceeded { bundle, .. } = task.state {
            // The preview reader verified the codec, artifact namespace and
            // size limit against the canonical accepted result bundle.
            let reference = bundle::artifact_return(&bundle).ok_or(CommandError::Format)?;
            if !references.contains(reference) {
                references.push(reference.clone());
            }
        }
    }
    Ok(references)
}

pub(super) fn validate_admissions(
    conn: &Connection,
    deployment: &Deployment,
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
    let mut previous = 0_i64;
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
        for (worker, facts) in policy.workers {
            require(
                placement::registered_slot(conn, deployment, &worker)? == facts.slot
                    && approved_workers.insert(worker),
            )?;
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
