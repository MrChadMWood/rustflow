//! Proof of a stock local-CAS JSON cut, with or without configured placement,
//! or of a configured scalar cut. The cut may be retained passively or
//! deliberately activated; queued work has never been dispatched and runs only
//! under a fresh incarnation.

use super::*;
use flow_core::worker_policy::prebound::check_accepted;

pub(super) fn validate_settled(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    head: Option<i64>,
) -> Result<BTreeMap<String, ArtifactRef>, Error> {
    // A configured graph without managed objects keeps only scalar results.
    let plan = match ordinary_object::read(tx, deployment)? {
        Some(plan) if plan.local_cas() || plan.configured_s3() => Some(plan),
        None if head.is_some() && !ordinary_object::exists(tx)? => None,
        _ => return Err(Error::UnsupportedFormat),
    };
    if has_link(tx)? {
        return Err(Error::UnsupportedFormat);
    }
    let placed = head.is_some();
    validate(
        tx.query_one(include_str!("../recovery.sql"), &[&false, &placed, &false])?
            .try_get(0)?
            && tx
                .query_one(
                    include_str!("placed_json.sql"),
                    &[&deployment.incarnation, &placed],
                )?
                .try_get(0)?,
    )?;
    restore::validate_task_history(tx, deployment)?;
    // The preview projection validates the closed graph, the canonical
    // bundles and the fixed retry's exact stored timing and successor epoch.
    let tasks = read_tasks_with_objects(tx, deployment, None, plan.as_ref())?;
    validate(!tasks.is_empty())?;
    if let Some(head) = head {
        let names = tasks.iter().map(|task| task.name.clone()).collect();
        let graph_revision = match &plan {
            Some(plan) => plan.revision.clone(),
            None => {
                let revisions = tx.query(
                    "SELECT DISTINCT revision FROM flow_native_v1.invocation LIMIT 2",
                    &[],
                )?;
                let [revision] = revisions.as_slice() else {
                    return Err(Error::Invariant);
                };
                revision.try_get(0)?
            }
        };
        validate_admissions(tx, &names, &graph_revision, head)?;
    }
    let mut references = BTreeMap::new();
    for task in tasks {
        match task.state {
            TaskState::ObjectSucceeded { bundle, .. } => {
                // The retained plan fixes where every accepted object lives.
                let reference = if plan.as_ref().is_some_and(|plan| plan.configured_s3()) {
                    bundle::s3_return(&bundle)
                } else {
                    bundle::local_return(&bundle)
                }
                .ok_or(Error::Invariant)?;
                remember(&mut references, reference.clone())?;
            }
            TaskState::Succeeded { bundle, .. } => {
                // Opted-in local bytes of a configured scalar result.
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

/// Check each retained policy revision against the workers it approved and
/// the attempts it admitted. A revision approves workers registered under
/// exactly one recorded incarnation. Old registrations are history only:
/// claims still require the current deployment.
pub(super) fn validate_admissions(
    tx: &mut Transaction<'_>,
    tasks: &BTreeSet<String>,
    graph_revision: &str,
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
            policy.verify_offline_definitions(graph_revision)?;
            previous = revision;
            let workers: Vec<_> = policy.workers.keys().cloned().collect();
            let registered = tx.query(
                "SELECT incarnation, logical_id, deployment FROM flow_native_v1.worker
                 WHERE incarnation = ANY($1)",
                &[&workers],
            )?;
            validate(registered.len() == workers.len())?;
            let mut admitted_under = None;
            for worker in registered {
                let incarnation: String = worker.try_get(0)?;
                let slot: &str = worker.try_get(1)?;
                let deployment: String = worker.try_get(2)?;
                validate(
                    policy
                        .workers
                        .get(&incarnation)
                        .is_some_and(|facts| facts.slot == slot)
                        && *admitted_under.get_or_insert_with(|| deployment.clone()) == deployment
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
