//! Read-only proof of supplied ordinary task inputs within one native revision.

use super::*;
use local_preview::{NAMESPACE, OrdinaryInputBindings, RUN, TaskSnapshot, TaskState};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const MAX_EDGES: usize = 512;

#[derive(Serialize)]
pub struct OrdinaryAncestry {
    deployment: Deployment,
    root: InvocationId,
    nodes: Vec<OrdinaryNode>,
    edges: Vec<DataEdge>,
}

#[derive(Serialize)]
struct OrdinaryNode {
    task: String,
    attempt: String,
    commit: String,
    outcome: String,
    control_only: Vec<String>,
}

#[derive(Serialize)]
struct DataEdge {
    consumer: String,
    input: String,
    upstream: String,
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
        require(
            preview_retry::unconfigured_route(&tx)?
                && !predecessors::control_graph(&tx)?
                && !predecessors::deadline_graph(&tx)?
                && !local_preview::loss_recovery_graph(&tx)?
                && !named_returns::local_graph(&tx)?,
        )?;
        let read = Self::read_preview_with_inputs(&tx, None, now(&tx)?)?;
        let revision = read.revision.ok_or(Rejection::Conflict)?;
        let bindings = read.inputs.ok_or(Rejection::Conflict)?;
        let root = InvocationId {
            run: RUN.into(),
            revision,
            task: task.into(),
        };
        let ancestry = OrdinaryAncestry::project(
            &self.deployment,
            root,
            attempt,
            &read.tasks,
            &bindings,
            |id| accepted(&tx, &self.deployment, id),
        )?;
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
        mut accepted: impl FnMut(&InvocationId) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<Self, E> {
        let tasks: BTreeMap<_, _> = tasks.iter().map(|row| (row.name.as_str(), row)).collect();
        let task = root.task.as_str();
        let mut seen = BTreeSet::from([task]);
        let mut pending = VecDeque::from([task]);
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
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
            if completion.fence.deployment != *deployment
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
                if seen.insert(upstream.as_str()) {
                    pending.push_back(upstream.as_str());
                }
                edges.push(DataEdge {
                    consumer: name.into(),
                    input: input.clone(),
                    upstream: upstream.clone(),
                });
            }
            nodes.push(OrdinaryNode {
                task: name.into(),
                attempt: completion.fence.attempt,
                commit: completion.commit,
                outcome: completion.outcome,
                control_only,
            });
        }
        Ok(Self {
            deployment: deployment.clone(),
            root,
            nodes,
            edges,
        })
    }
}

fn succeeded(row: &TaskSnapshot) -> bool {
    matches!(
        row.state,
        TaskState::Succeeded { .. } | TaskState::ObjectSucceeded { .. }
    )
}

fn accepted(tx: &Connection, deployment: &Deployment, id: &InvocationId) -> Result<Completion> {
    let commit: String = tx
        .query_row(
            "SELECT a.commit_id
             FROM accepted a JOIN invocation i USING (run, revision, task, epoch)
             JOIN outcome_outbox o USING (commit_id)
             WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3)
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
    Ok(lookup(tx, &deployment.namespace, &commit)?
        .ok_or(CommandError::Format)?
        .completion)
}
