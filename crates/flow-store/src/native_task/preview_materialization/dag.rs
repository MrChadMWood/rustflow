//! Dedicated graph binding; execution still uses ordinary native commands.

use super::*;
use serde::Deserialize;
use std::collections::BTreeSet;

const MAX_FOLLOWERS: usize = 3;

impl PreviewMaterialization {
    /// Bind an ordinary scalar follower to this producer and task name. Only
    /// identities/digests travel in the invocation; there are no data inputs.
    pub fn follower(&self, task: &str) -> Invocation {
        let revision = &self.invocation.id.revision;
        Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: task.into(),
            },
            definition: blob_digest(
                json!([
                    "rustflow/local-materialization/v1/follower",
                    revision,
                    self.invocation.id.task,
                    self.contract.digest(),
                    task,
                ])
                .to_string()
                .as_bytes(),
            ),
            inputs: blob_digest(b"rustflow/local-materialization/v1/follower/no-inputs"),
            output_contract: local_preview::output_contract(),
            loss_policy: LossPolicy::Hold,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Canonical bounded materialization graph shared by the local backends.
pub struct Plan {
    assets: Vec<String>,
    // Canonical order is topological, breaking ties by name.
    followers: Vec<(String, Vec<String>)>,
}

impl Plan {
    /// Validate the followers and pin them to the single root.
    pub fn new(root: &PreviewMaterialization, followers: &[(String, Vec<String>)]) -> Result<Self> {
        require((1..=MAX_FOLLOWERS).contains(&followers.len()))?;
        let root_key = &root.invocation.id.task;
        let mut pending = BTreeMap::new();
        for (task, after) in followers {
            require(
                valid_key(task) && task != root_key && (1..=MAX_FOLLOWERS).contains(&after.len()),
            )?;
            let after =
                canonical_predecessors(&root.follower(task).id, after).ok_or(Rejection::Invalid)?;
            require(pending.insert(task.clone(), after).is_none())?;
        }
        let mut ordered = Vec::with_capacity(pending.len());
        let mut visited = BTreeSet::from([root_key.clone()]);
        while !pending.is_empty() {
            let next = pending
                .iter()
                .find(|(_, after)| after.iter().all(|key| visited.contains(key)))
                .map(|(task, _)| task.clone())
                .ok_or(Rejection::Invalid)?;
            let after = pending.remove(&next).ok_or(CommandError::Format)?;
            visited.insert(next.clone());
            ordered.push((next, after));
        }
        Ok(Self {
            assets: root.assets().to_vec(),
            followers: ordered,
        })
    }

    /// Serialize the exact graph in canonical order.
    pub fn canonical(&self) -> Result<String> {
        serde_json::to_string(self).map_err(|_| CommandError::Format)
    }

    /// Validated follower task names and control predecessors.
    pub fn followers(&self) -> &[(String, Vec<String>)] {
        &self.followers
    }

    pub(super) fn submit(
        self,
        tx: &Connection,
        deployment: &Deployment,
        root: &PreviewMaterialization,
    ) -> Result<()> {
        for (task, after) in &self.followers {
            SqliteTaskStore::prepare_bound_submission(
                &root.follower(task),
                None,
                after,
                None,
                None,
                Some(placement::CompletionPin::PreviewMaterializationFollower),
            )?(tx, deployment)?;
        }
        let id = &root.invocation.id;
        tx.execute(
            "INSERT INTO preview_materialization_dag VALUES (1,?1,?2,?3,?4)",
            params![id.run, id.revision, id.task, self.canonical()?],
        )?;
        Ok(())
    }
}

pub(in crate::native_task) fn installed(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_materialization_dag)",
        [],
        |r| r.get(0),
    )?)
}

pub(super) struct Graph {
    pub(super) root: PreviewMaterialization,
    followers: Vec<StoredInvocation>,
}

impl Graph {
    /// Validate the canonical retained graph and every immutable native pin.
    pub(super) fn read(tx: &Connection) -> Result<Option<Self>> {
        let Some((id, raw)) = tx.query_row(
            "SELECT run,revision,task,plan FROM preview_materialization_dag WHERE singleton = 1",
            [], |r| Ok((read_id(r)?, r.get::<_, String>(3)?)),
        ).optional()? else { return Ok(None) };
        let retained: Plan = serde_json::from_str(&raw).map_err(|_| CommandError::Format)?;
        let root = PreviewMaterialization::new_batch(&id.task, &id.revision, &retained.assets)
            .map_err(|_| CommandError::Format)?;
        let expected = Plan::new(&root, &retained.followers).map_err(|_| CommandError::Format)?;
        if id != root.invocation.id
            || raw != expected.canonical()?
            || !tx.query_row(
                "SELECT count(*) = ?1 FROM (SELECT 1 FROM invocation LIMIT 5)",
                [1 + expected.followers.len() as i64],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(CommandError::Format);
        }
        let writes = root
            .contract
            .writes(NAMESPACE)
            .map_err(|_| CommandError::Format)?;
        let assets = (root.assets().len() > 1).then(|| json!(root.assets()).to_string());
        check_binding(
            tx,
            &root.invocation,
            &[],
            Some(&writes),
            Some(&root.contract.canonical_json()),
            assets.as_deref(),
        )?;
        let followers = expected
            .followers
            .iter()
            .map(|(task, after)| check_binding(tx, &root.follower(task), after, None, None, None))
            .collect::<Result<_>>()?;
        Ok(Some(Self { root, followers }))
    }

    /// All attempt/outbox rows must belong to a validated root or follower.
    /// A follower failure or hold does not change the producer's projection.
    pub(super) fn follower_counts(
        &self,
        tx: &Connection,
        deployment: &Deployment,
    ) -> Result<(i64, i64)> {
        let (mut attempts, mut accepted) = (0, 0);
        for stored in &self.followers {
            let id = &stored.invocation.id;
            let attempt: Option<(String, String, String)> = tx.query_row(
                "SELECT a.state,a.id,a.worker FROM attempt a JOIN worker w ON w.incarnation = a.worker
                 WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,1)
                 AND a.deadline > 0 AND a.deployment = ?4 AND w.deployment = a.deployment
                 AND a.placement_revision IS NULL AND a.dispatch_gate IS NULL",
                params![id.run, id.revision, id.task, deployment.incarnation],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).optional()?;
            if attempt
                .as_ref()
                .is_some_and(|(_, key, worker)| !valid_key(key) || !valid_key(worker))
                || (stored.epoch == 1
                    && predecessors::successful(tx, id, &stored.predecessors)?.is_none())
            {
                return Err(CommandError::Format);
            }
            match (stored.epoch, stored.state.as_str(), attempt.as_ref()) {
                (0, "ready" | "cancelled", None) => (),
                (1, "claimed", Some((state, _, _))) if state == "dispatch" => attempts += 1,
                (1, "held" | "cancel_held", Some((state, _, _))) if state == "held" => {
                    attempts += 1
                }
                (1, "accepted", Some((state, key, worker))) if state == "accepted" => {
                    let (completion, bytes) = super::accepted(tx, deployment, id, key, worker)?;
                    match (completion.status, bytes) {
                        (OutcomeStatus::Failed, None) => (),
                        (OutcomeStatus::Succeeded, Some(bytes))
                            if bundle::decode_retained_bundle(
                                &bytes,
                                true,
                                &completion.outcome,
                                NAMESPACE,
                            )?
                            .is_inline_ordinary() => {}
                        _ => return Err(CommandError::Format),
                    }
                    attempts += 1;
                    accepted += 1;
                }
                _ => return Err(CommandError::Format),
            }
        }
        Ok((attempts, accepted))
    }
}

fn check_binding(
    tx: &Connection,
    expected: &Invocation,
    after: &[String],
    writes: Option<&flow_model::protected_admission::WriteSet>,
    outputs: Option<&str>,
    assets: Option<&str>,
) -> Result<StoredInvocation> {
    let id = &expected.id;
    let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
    let canonical_after = serde_json::to_string(after).map_err(|_| CommandError::Format)?;
    if &stored.invocation != expected || stored.placement.is_some() || stored.retry.is_some()
         || stored.predecessors != canonical_after
        || !write_scope::matches_declaration(tx, id, writes)?
        || !tx.query_row(
            "SELECT scope_count = ?4 AND required_outputs IS ?5 AND preview_materialization_assets IS ?6
             AND capture_contract IS NULL AND consumption_contract IS NULL AND protected_binding IS NULL
             AND protected_consumption IS NULL AND gated_dispatch = 0 AND gated_recipe IS NULL
             AND once_only = 0 AND combined_plan IS NULL
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task, writes.map_or(0, |w| w.scopes().len() as i64), outputs, assets],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Err(CommandError::Format);
    }
    Ok(stored)
}

/// Determine the reserved-run role and assert the bound follower contracts.
/// The one-producer route has no DAG plan and cannot contain any other task.
pub(in crate::native_task) fn is_follower(tx: &Connection, id: &InvocationId) -> Result<bool> {
    if let Some(graph) = Graph::read(tx)? {
        if graph.root.invocation.id == *id {
            return Ok(false);
        }
        if graph
            .followers
            .iter()
            .any(|stored| stored.invocation.id == *id)
        {
            return Ok(true);
        }
        return Err(CommandError::Format);
    }
    if coverage::read_contract(tx, id)?.is_none() {
        return Err(CommandError::Format);
    }
    Ok(false)
}
