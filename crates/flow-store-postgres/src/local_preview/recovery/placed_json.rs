//! Passive proof of a terminal local JSON graph under its original authority.

use super::*;
use flow_core::worker_policy::prebound::check_accepted;
use std::io;

pub(super) fn validate_settled(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    head: i64,
) -> Result<BTreeMap<String, ArtifactRef>, Error> {
    let plan = ordinary_object::read(tx, deployment)?.ok_or(Error::UnsupportedFormat)?;
    if !plan.local_cas() || has_link(tx)? {
        return Err(Error::UnsupportedFormat);
    }
    validate(
        tx.query_one(include_str!("../recovery.sql"), &[&false, &true])?
            .try_get(0)?
            && tx
                .query_one(include_str!("placed_json.sql"), &[&deployment.incarnation])?
                .try_get(0)?,
    )?;
    restore::validate_task_history(tx, deployment)?;
    // The preview projection validates the closed graph, the canonical
    // bundles and the fixed retry's exact stored timing and successor epoch.
    let tasks = read_tasks_with_objects(tx, deployment, None, Some(&plan))?;
    let names = tasks.iter().map(|task| task.name.clone()).collect();
    validate_admissions(tx, deployment, &names, head)?;
    let mut references = BTreeMap::new();
    for task in tasks {
        if let TaskState::ObjectSucceeded { bundle, .. } = task.state {
            let reference = bundle::local_return(&bundle).ok_or(Error::Invariant)?;
            remember(&mut references, reference.clone())?;
        }
    }
    Ok(references)
}

fn validate_admissions(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    tasks: &BTreeSet<String>,
    head: i64,
) -> Result<(), Error> {
    tx.batch_execute(
        "DECLARE passive_placement NO SCROLL CURSOR FOR
         SELECT revision, snapshot FROM flow_native_v1.placement_policy ORDER BY revision",
    )?;
    let mut previous = 0_i64;
    let mut approved = BTreeSet::new();
    loop {
        let rows = tx.query("FETCH FORWARD 16 FROM passive_placement", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let revision: i64 = row.try_get(0)?;
            let bytes: &[u8] = row.try_get(1)?;
            let policy: PolicySnapshot =
                serde_json::from_slice(bytes).map_err(|_| Error::Invariant)?;
            validate(
                previous.checked_add(1) == Some(revision)
                    && &policy.tasks == tasks
                    && policy.encode_for_activation()? == bytes,
            )?;
            previous = revision;
            let workers: Vec<_> = policy.workers.keys().cloned().collect();
            let registered = tx.query(
                "SELECT incarnation, logical_id FROM flow_native_v1.worker
                 WHERE deployment = $1 AND incarnation = ANY($2)",
                &[&deployment.incarnation, &workers],
            )?;
            validate(registered.len() == workers.len())?;
            for worker in registered {
                let incarnation: String = worker.try_get(0)?;
                let slot: &str = worker.try_get(1)?;
                validate(
                    policy
                        .workers
                        .get(&incarnation)
                        .is_some_and(|facts| facts.slot == slot)
                        && approved.insert(incarnation),
                )?;
            }
            for claim in tx.query(
                "SELECT i.definition, i.placement, a.worker, w.logical_id
                 FROM flow_native_v1.attempt a JOIN flow_native_v1.invocation i USING (run,revision,task)
                 JOIN flow_native_v1.worker w ON w.incarnation = a.worker
                 WHERE a.placement_revision = $1",
                &[&revision],
            )? {
                validate(
                    check_accepted(bytes, claim.try_get(1)?, claim.try_get(0)?,
                                   claim.try_get(2)?, claim.try_get(3)?).is_ok(),
                )?;
            }
        }
    }
    tx.batch_execute("CLOSE passive_placement")?;
    validate(previous == head)
}

pub(super) fn verify_objects(
    references: BTreeMap<String, ArtifactRef>,
    cas: Option<&LocalArtifacts>,
) -> Result<(), Error> {
    let deadline = Instant::now() + Duration::from_secs(30);
    for reference in references.values() {
        cas.ok_or(Error::Artifact(flow_model::Error("ARTIFACT_ROOT_REQUIRED")))?
            .copy_verified(reference, io::sink(), reference.byte_count(), deadline)
            .map_err(Error::Artifact)?;
    }
    Ok(())
}
