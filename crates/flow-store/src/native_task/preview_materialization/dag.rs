//! Dedicated graph binding; execution still uses ordinary native commands.

use super::*;
use serde::Deserialize;
use std::collections::BTreeSet;

const MAX_FOLLOWERS: usize = 3;
const MAX_GATED_FOLLOWERS: usize = 2;

impl PreviewMaterialization {
    /// Bind an ordinary scalar task to this producer and task name. Only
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
        Ok(Self {
            assets: root.assets().to_vec(),
            followers: order_followers(root, None, followers)?,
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
}

fn order_followers(
    producer: &PreviewMaterialization,
    prerequisite: Option<&str>,
    followers: &[(String, Vec<String>)],
) -> Result<Vec<(String, Vec<String>)>> {
    let producer_key = producer.invocation.id.task.as_str();
    let mut pending = BTreeMap::new();
    for (task, after) in followers {
        require(
            valid_key(task)
                && task != producer_key
                && Some(task.as_str()) != prerequisite
                && (1..=MAX_FOLLOWERS).contains(&after.len())
                // A dependency on the prerequisite alone does not make this a
                // producer descendant. Every other visited node does.
                && after.iter().any(|task| Some(task.as_str()) != prerequisite),
        )?;
        let after =
            canonical_predecessors(&producer.follower(task).id, after).ok_or(Rejection::Invalid)?;
        require(pending.insert(task.clone(), after).is_none())?;
    }
    let mut ordered = Vec::with_capacity(pending.len());
    let mut visited = BTreeSet::from([producer_key.to_owned()]);
    visited.extend(prerequisite.map(str::to_owned));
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
    Ok(ordered)
}

/// Retained extension for a producer with one ordinary prerequisite.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatedPlan {
    assets: Vec<String>,
    prerequisite: String,
    followers: Vec<(String, Vec<String>)>,
}

#[derive(Deserialize)]
#[serde(untagged)]
/// Exact retained materialization graph, with or without a prerequisite.
pub enum RetainedPlan {
    /// The producer is the root.
    Root(Plan),
    /// One ordinary task gates the producer.
    Gated(GatedPlan),
}

impl RetainedPlan {
    /// Validate a bounded graph with one ordinary prerequisite.
    pub fn gated(
        producer: &PreviewMaterialization,
        prerequisite: &str,
        followers: &[(String, Vec<String>)],
    ) -> Result<Self> {
        require(
            valid_key(prerequisite)
                && prerequisite != producer.invocation.id.task
                && followers.len() <= MAX_GATED_FOLLOWERS,
        )?;
        Ok(Self::Gated(GatedPlan {
            assets: producer.assets().to_vec(),
            prerequisite: prerequisite.into(),
            followers: order_followers(producer, Some(prerequisite), followers)?,
        }))
    }

    /// Required-success predecessors of the producer.
    pub fn producer_after(&self) -> &[String] {
        match self {
            Self::Root(_) => &[],
            Self::Gated(plan) => std::slice::from_ref(&plan.prerequisite),
        }
    }

    fn assets(&self) -> &[String] {
        match self {
            Self::Root(plan) => &plan.assets,
            Self::Gated(plan) => &plan.assets,
        }
    }

    /// Ordinary descendants and their required-success predecessors.
    pub fn followers(&self) -> &[(String, Vec<String>)] {
        match self {
            Self::Root(plan) => plan.followers(),
            Self::Gated(plan) => &plan.followers,
        }
    }

    /// Serialize the exact graph in its canonical representation.
    pub fn canonical(&self) -> Result<String> {
        match self {
            Self::Root(plan) => plan.canonical(),
            Self::Gated(plan) => serde_json::to_string(plan).map_err(|_| CommandError::Format),
        }
    }

    /// Revalidate retained bytes against the exact producer and canonical form.
    pub fn parse(producer: &PreviewMaterialization, raw: &str) -> Result<Self> {
        let retained: Self = serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
        retained.validate(producer, raw)
    }

    fn validate(self, producer: &PreviewMaterialization, raw: &str) -> Result<Self> {
        let expected = match self {
            Self::Root(plan) => Plan::new(producer, plan.followers()).map(Self::Root),
            Self::Gated(plan) => Self::gated(producer, &plan.prerequisite, &plan.followers),
        }
        .map_err(|_| CommandError::Format)?;
        if raw != expected.canonical()? {
            return Err(CommandError::Format);
        }
        Ok(expected)
    }

    pub(super) fn submit(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        producer: &PreviewMaterialization,
    ) -> Result<()> {
        for (task, after) in self.followers() {
            submit_ordinary(tx, deployment, producer, task, after)?;
        }
        let id = &producer.invocation.id;
        tx.execute(
            "INSERT INTO preview_materialization_dag VALUES (1,?1,?2,?3,?4)",
            params![id.run, id.revision, id.task, self.canonical()?],
        )?;
        Ok(())
    }
}

pub(super) fn submit_ordinary(
    tx: &Connection,
    deployment: &Deployment,
    producer: &PreviewMaterialization,
    task: &str,
    after: &[String],
) -> Result<()> {
    SqliteTaskStore::prepare_bound_submission(
        &producer.follower(task),
        None,
        after,
        None,
        None,
        Some(placement::CompletionPin::PreviewMaterializationFollower),
    )?(tx, deployment)
}

pub(in crate::native_task) fn installed(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_materialization_dag)",
        [],
        |r| r.get(0),
    )?)
}

pub(super) struct Graph {
    pub(super) producer: PreviewMaterialization,
    pub(super) producer_row: StoredInvocation,
    ordinary: Vec<StoredInvocation>,
}

impl Graph {
    /// Validate the canonical retained graph and every immutable native pin.
    pub(super) fn read(tx: &Connection) -> Result<Option<Self>> {
        let Some((id, raw)) = tx.query_row(
            "SELECT run,revision,task,plan FROM preview_materialization_dag WHERE singleton = 1",
            [], |r| Ok((read_id(r)?, r.get::<_, String>(3)?)),
        ).optional()? else { return Ok(None) };
        let retained: RetainedPlan =
            serde_json::from_str(&raw).map_err(|_| CommandError::Format)?;
        let producer = PreviewMaterialization::new_batch(&id.task, &id.revision, retained.assets())
            .map_err(|_| CommandError::Format)?;
        let expected = retained.validate(&producer, &raw)?;
        let after = expected.producer_after();
        if id != producer.invocation.id
            || !tx.query_row(
                "SELECT count(*) = ?1 FROM (SELECT 1 FROM invocation LIMIT 5)",
                [1 + after.len() as i64 + expected.followers().len() as i64],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(CommandError::Format);
        }
        let writes = producer
            .contract
            .writes(NAMESPACE)
            .map_err(|_| CommandError::Format)?;
        let assets = (producer.assets().len() > 1).then(|| json!(producer.assets()).to_string());
        let producer_row = check_binding(
            tx,
            &producer.invocation,
            after,
            Some(&writes),
            Some(&producer.contract.canonical_json()),
            assets.as_deref(),
        )?;
        let ordinary = after
            .iter()
            .map(|task| (task, &[][..]))
            .chain(
                expected
                    .followers()
                    .iter()
                    .map(|(task, after)| (task, after.as_slice())),
            )
            .map(|(task, after)| {
                check_binding(tx, &producer.follower(task), after, None, None, None)
            })
            .collect::<Result<_>>()?;
        Ok(Some(Self {
            producer,
            producer_row,
            ordinary,
        }))
    }

    /// Validate ordinary attempts/receipts so inspection can account for every
    /// row, while projecting only the producer's own state and evidence.
    pub(super) fn ordinary_counts(
        &self,
        tx: &Connection,
        deployment: &Deployment,
    ) -> Result<(i64, i64)> {
        let (mut attempts, mut accepted) = (0, 0);
        for stored in &self.ordinary {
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

/// Determine the reserved-run role and assert all bound graph contracts.
/// The one-producer route has no DAG plan and cannot contain any other task.
pub(in crate::native_task) fn is_ordinary(tx: &Connection, id: &InvocationId) -> Result<bool> {
    if let Some(graph) = Graph::read(tx)? {
        if graph.producer.invocation.id == *id {
            return Ok(false);
        }
        if graph
            .ordinary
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
