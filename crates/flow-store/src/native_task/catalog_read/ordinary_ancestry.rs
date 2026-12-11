//! Read-only proof of supplied ordinary task inputs within one native revision.

use super::*;
use local_preview::{MAX_TASKS, NAMESPACE, RUN, TaskSnapshot, TaskState};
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
    /// Resolve one exact accepted attempt. The saved plan's input maps are
    /// witnesses for the existing invocation digests, never a source of receipts.
    #[doc(hidden)]
    pub fn read_ordinary_ancestry(
        &self,
        task: &str,
        attempt: &str,
        bindings: &BTreeMap<String, BTreeMap<String, String>>,
    ) -> Result<OrdinaryAncestry> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && self.deployment.namespace == NAMESPACE
                && valid_key(task)
                && valid_key(attempt)
                && bindings.len() <= MAX_TASKS as usize,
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
        let (revision, tasks) = Self::read_local_preview(&tx)?;
        let revision = revision.ok_or(Rejection::Conflict)?;
        let tasks: BTreeMap<_, _> = tasks.iter().map(|row| (row.name.as_str(), row)).collect();
        let root = InvocationId {
            run: RUN.into(),
            revision,
            task: task.into(),
        };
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
            let (completion, input_digest) = accepted(&tx, &self.deployment, &id, row)?;
            require(name != task || completion.fence.attempt == attempt)?;
            let inputs = bindings.get(name).ok_or(Rejection::Conflict)?;
            require(
                inputs.len() <= MAX_EDGES - edges.len()
                    && inputs.iter().all(|(input, upstream)| {
                        valid_key(input) && row.predecessors.binary_search(upstream).is_ok()
                    }),
            )?;
            // This is the ordinary Graph::build_with input digest. The stored
            // predecessor set alone does not distinguish DATA from control.
            let mut bytes = b"rustflow/local-preview/bindings/v1\0".to_vec();
            serde_json::to_writer(&mut bytes, inputs).map_err(|_| CommandError::Format)?;
            require(flow_model::identity::blob_digest(&bytes) == input_digest)?;

            let supplied: BTreeSet<_> = inputs.values().collect();
            let mut control_only = Vec::new();
            for parent in &row.predecessors {
                // Admission required success of this exact same-revision key.
                // The unique, immutable accepted receipt cannot be superseded.
                let parent_row = tasks.get(parent.as_str()).ok_or(CommandError::Format)?;
                require(succeeded(parent_row))?;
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
        tx.commit()?;
        Ok(OrdinaryAncestry {
            deployment: self.deployment.clone(),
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

fn accepted(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    row: &TaskSnapshot,
) -> Result<(Completion, String)> {
    require(succeeded(row))?;
    let (commit, inputs): (String, String) = tx
        .query_row(
            "SELECT a.commit_id, i.inputs
             FROM accepted a JOIN invocation i USING (run, revision, task, epoch)
             JOIN outcome_outbox o USING (commit_id)
             WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3)
               AND a.epoch = 1 AND a.succeeded = 1 AND a.bundled = 1
               AND a.captured = 0 AND a.consumption IS NULL AND a.reconciled = 0
               AND a.named_input IS NULL AND a.named_bundle = 0
               AND a.cutoff_accepted_at_ms IS NULL
               AND i.origin_required = 0 AND i.executable_origin IS NULL",
            params![id.run, id.revision, id.task],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or(Rejection::Conflict)?;
    let completion = lookup(tx, &deployment.namespace, &commit)?
        .ok_or(CommandError::Format)?
        .completion;
    require(completion.fence.deployment == *deployment && completion.fence.invocation == *id)?;
    Ok((completion, inputs))
}
