//! Read-only proof of supplied ordinary task inputs, including direct rerun pins.

use super::*;
use flow_core::worker_policy::prebound::check_accepted;
use local_preview::{NAMESPACE, OrdinaryInputBindings, PreviewRerun, RUN, TaskSnapshot, TaskState};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const MAX_EDGES: usize = 512;

#[derive(Serialize)]
pub struct OrdinaryAncestry {
    deployment: Deployment,
    root: InvocationId,
    nodes: Vec<OrdinaryNode>,
    edges: Vec<DataEdge>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent: Option<RetainedParent>,
}

#[derive(Serialize)]
struct RetainedParent {
    deployment: Deployment,
    revision: String,
    nodes: Vec<RetainedNode>,
}

#[derive(Serialize)]
struct RetainedNode {
    invocation: InvocationId,
    deployment: Deployment,
    attempt: String,
    epoch: i64,
    commit: String,
    outcome: String,
}

#[derive(Serialize)]
struct OrdinaryNode {
    task: String,
    attempt: String,
    commit: String,
    outcome: String,
    control_only: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deployment: Option<Deployment>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    retained_control_only: Vec<String>,
}

#[derive(Serialize)]
struct DataEdge {
    consumer: String,
    input: String,
    upstream: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    upstream_scope: Option<&'static str>,
}

impl SqliteTaskStore {
    /// Resolve one exact accepted attempt using the original retained input maps.
    #[doc(hidden)]
    pub fn read_ordinary_ancestry(&self, task: &str, attempt: &str) -> Result<OrdinaryAncestry> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && self.deployment.namespace == NAMESPACE
                && valid_key(task)
                && valid_key(attempt),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let link = preview_rerun_target::read_validated_link(&tx)?;
        // A placed graph can only have a verified input map if it has the
        // retained built-in JSON plan (checked by ordinary_inputs::read).
        let placed = preview_placement::mode(&tx)?.is_some();
        require(
            (link.is_some() || placed || preview_retry::unconfigured_route(&tx)?)
                && !predecessors::control_graph(&tx)?
                && !predecessors::deadline_graph(&tx)?
                && !local_preview::loss_recovery_graph(&tx)?
                && !named_returns::local_graph(&tx)?,
        )?;
        let read = Self::read_preview_with_inputs(&tx, None, now(&tx)?)?;
        let ancestry = match &link {
            Some(link) => {
                // Body repair preserves the named inputs and predecessor split.
                // Use the map sealed into the linked revision, including for repairs.
                require(read.inputs.is_none())?;
                OrdinaryAncestry::project_linked(
                    &self.deployment,
                    task,
                    attempt,
                    &read.tasks,
                    link,
                    |id| accepted(&tx, &self.deployment, id, false),
                )?
            }
            None => {
                let root = InvocationId {
                    run: RUN.into(),
                    revision: read.revision.ok_or(Rejection::Conflict)?,
                    task: task.into(),
                };
                OrdinaryAncestry::project(
                    &self.deployment,
                    root,
                    attempt,
                    &read.tasks,
                    read.inputs.as_ref().ok_or(Rejection::Conflict)?,
                    |id| accepted(&tx, &self.deployment, id, placed),
                )?
            }
        };
        tx.commit()?;
        Ok(ancestry)
    }
}

impl OrdinaryAncestry {
    /// Traverse already verified graph pins. The adapter resolves each DATA
    /// node's precise accepted receipt in the same read-only store snapshot.
    #[doc(hidden)]
    pub fn project<E: From<Rejection>>(
        deployment: &Deployment,
        root: InvocationId,
        attempt: &str,
        tasks: &[TaskSnapshot],
        bindings: &OrdinaryInputBindings,
        accepted: impl FnMut(&InvocationId) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<Self, E> {
        Self::project_cut(deployment, root, attempt, tasks, bindings, None, accepted)
    }

    /// Project the exact target receipts and stop at the direct parent
    /// receipts sealed in the validated link. The adapter must verify the
    /// link against the target graph in the same native read snapshot.
    #[doc(hidden)]
    pub fn project_linked<E: From<Rejection>>(
        deployment: &Deployment,
        task: &str,
        attempt: &str,
        tasks: &[TaskSnapshot],
        link: &PreviewRerun,
        accepted: impl FnMut(&InvocationId) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<Self, E> {
        let inputs = link.supplied_inputs.as_ref().ok_or(Rejection::Conflict)?;
        let root = InvocationId {
            run: RUN.into(),
            revision: link.revision().map_err(|_| Rejection::Conflict)?,
            task: task.into(),
        };
        Self::project_cut(
            deployment,
            root,
            attempt,
            tasks,
            &inputs.bindings,
            Some(link),
            accepted,
        )
    }

    fn project_cut<E: From<Rejection>>(
        deployment: &Deployment,
        root: InvocationId,
        attempt: &str,
        tasks: &[TaskSnapshot],
        bindings: &OrdinaryInputBindings,
        link: Option<&PreviewRerun>,
        mut accepted: impl FnMut(&InvocationId) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<Self, E> {
        let tasks: BTreeMap<_, _> = tasks.iter().map(|row| (row.name.as_str(), row)).collect();
        let linked_tasks: BTreeMap<_, _> = link
            .iter()
            .flat_map(|link| link.tasks.iter().map(|row| (row.name.as_str(), row)))
            .collect();
        let parent_receipts = link
            .and_then(|link| link.supplied_inputs.as_ref())
            .map(|inputs| &inputs.parent_receipts);
        let task = root.task.as_str();
        let mut seen = BTreeSet::from([task]);
        let mut pending = VecDeque::from([task]);
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        let mut parent_nodes = BTreeMap::new();
        while let Some(name) = pending.pop_front() {
            let row = tasks.get(name).ok_or(Rejection::Conflict)?;
            let id = InvocationId {
                task: name.into(),
                ..root.clone()
            };
            if !succeeded(row) {
                return Err(Rejection::Conflict.into());
            }
            let completion = accepted(&id)?;
            if completion.fence.deployment.namespace != deployment.namespace
                || (link.is_none() && completion.fence.deployment != *deployment)
                || completion.fence.invocation != id
                || completion.fence.epoch != 1
                || completion.status != OutcomeStatus::Succeeded
                || (name == task && completion.fence.attempt != attempt)
            {
                return Err(Rejection::Conflict.into());
            }
            let inputs = bindings.get(name).ok_or(Rejection::Conflict)?;
            if inputs.len() > MAX_EDGES - edges.len() {
                return Err(Rejection::Conflict.into());
            }

            let supplied: BTreeSet<_> = inputs.values().collect();
            let mut control_only = Vec::new();
            for parent in &row.predecessors {
                // Admission required success of this exact same-revision key.
                // The unique, immutable accepted receipt cannot be superseded.
                if !tasks.get(parent.as_str()).is_some_and(|row| succeeded(row)) {
                    return Err(Rejection::Conflict.into());
                }
                if !supplied.contains(parent) {
                    control_only.push(parent.clone());
                }
            }
            for (input, upstream) in inputs {
                let from_parent = linked_tasks
                    .get(name)
                    .is_some_and(|task| task.retained.contains_key(upstream));
                if from_parent {
                    let retained = parent_receipts
                        .and_then(|receipts| receipts.get(upstream))
                        .ok_or(Rejection::Conflict)?;
                    parent_nodes
                        .entry(upstream)
                        .or_insert_with(|| RetainedNode {
                            invocation: retained.fence.invocation.clone(),
                            deployment: retained.fence.deployment.clone(),
                            attempt: retained.fence.attempt.clone(),
                            epoch: retained.fence.epoch,
                            commit: retained.commit.clone(),
                            outcome: retained.outcome.clone(),
                        });
                } else if seen.insert(upstream.as_str()) {
                    pending.push_back(upstream.as_str());
                }
                edges.push(DataEdge {
                    consumer: name.into(),
                    input: input.clone(),
                    upstream: upstream.clone(),
                    upstream_scope: link.map(|_| {
                        if from_parent {
                            "retained-parent"
                        } else {
                            "target"
                        }
                    }),
                });
            }
            nodes.push(OrdinaryNode {
                task: name.into(),
                attempt: completion.fence.attempt,
                commit: completion.commit,
                outcome: completion.outcome,
                control_only,
                deployment: link.map(|_| completion.fence.deployment),
                retained_control_only: linked_tasks
                    .get(name)
                    .into_iter()
                    .flat_map(|task| task.retained.keys())
                    .filter(|key| !supplied.contains(key))
                    .cloned()
                    .collect(),
            });
        }
        Ok(Self {
            deployment: deployment.clone(),
            root,
            nodes,
            edges,
            parent: link.map(|link| RetainedParent {
                deployment: link.parent.clone(),
                revision: link.parent_revision.clone(),
                nodes: parent_nodes.into_values().collect(),
            }),
        })
    }
}

fn succeeded(row: &TaskSnapshot) -> bool {
    matches!(
        row.state,
        TaskState::Succeeded { .. } | TaskState::ObjectSucceeded { .. }
    )
}

fn accepted(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    placed: bool,
) -> Result<Completion> {
    let commit: String = tx
        .query_row(
            "SELECT a.commit_id
             FROM accepted a JOIN invocation i USING (run, revision, task, epoch)
             JOIN outcome_outbox o USING (commit_id)
             JOIN attempt t USING (run, revision, task, epoch)
             WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3)
               AND i.state = 'accepted' AND t.state = 'accepted'
               AND a.epoch = 1 AND a.succeeded = 1 AND a.bundled = 1
               AND a.captured = 0 AND a.consumption IS NULL AND a.reconciled = 0
               AND a.named_input IS NULL AND a.named_bundle = 0
               AND a.cutoff_accepted_at_ms IS NULL
               AND i.origin_required = 0 AND i.executable_origin IS NULL",
            params![id.run, id.revision, id.task],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Rejection::Conflict)?;
    let completion = lookup(tx, &deployment.namespace, &commit)?
        .ok_or(CommandError::Format)?
        .completion;
    if placed {
        let (snapshot, binding, definition, slot): (Vec<u8>, Vec<u8>, String, String) = tx
            .query_row(
                "SELECT p.snapshot, i.placement, i.definition, w.logical_id
                 FROM attempt t JOIN invocation i USING (run, revision, task)
                 JOIN placement_policy p ON p.revision = t.placement_revision
                 JOIN worker w ON w.incarnation = t.worker AND w.deployment = t.deployment
                 WHERE t.id = ?1 AND t.deployment = ?2 AND ?3 = 'local:' || t.id",
                params![completion.fence.attempt, deployment.incarnation, commit],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?
            .ok_or(Rejection::Conflict)?;
        require(
            check_accepted(
                &snapshot,
                Some(&binding),
                &definition,
                &completion.fence.worker_incarnation,
                &slot,
            )
            .is_ok(),
        )?;
    }
    Ok(completion)
}
