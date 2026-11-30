//! Install and replace placement for one ordinary scalar/control preview graph.

use super::{
    local_preview::{NAMESPACE, output_contract},
    preview_rerun_target::read_link,
    preview_retry::{validate_request, verify_pins},
    *,
};
use flow_model::preview_submission::{PreviewSubmission, validate_preview_plan};
use std::collections::BTreeMap;

impl SqliteTaskStore {
    /// Bind a fresh scalar/control graph or replace the policy for the exact
    /// retained graph at `expected`. The caller supplies exact executable
    /// support, keyed by logical worker slot. This transaction assigns fresh
    /// incarnations and publishes the rewritten snapshot using native CAS.
    /// No replacement changes the authority of an already admitted attempt.
    /// Linked reruns, artifact graphs, and restore are outside this route.
    pub fn configure_local_preview(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        validate_preview_plan(tasks)?;
        require(
            expected.is_none_or(|revision| revision > 0)
                && bindings.len() == tasks.len()
                && snapshot.tasks.len() == tasks.len()
                && snapshot
                    .workers
                    .iter()
                    .all(|(slot, facts)| slot == &facts.slot),
        )?;
        let contract = output_contract();
        let placements = tasks
            .iter()
            .map(|task| {
                validate_request(&self.deployment, task.invocation, task.retry)?;
                require(task.invocation.output_contract == contract)?;
                let binding = bindings
                    .get(&task.invocation.id.task)
                    .ok_or(Rejection::Invalid)?;
                require(
                    binding.task == task.invocation.id.task
                        && snapshot.tasks.contains(&binding.task),
                )?;
                Ok(binding.encode_for_submit()?)
            })
            .collect::<Result<Vec<_>>>()?;
        let graph_revision = &tasks[0].invocation.id.revision;

        self.write(|tx, deployment| {
            if let Some(expected) = expected {
                if placement::head(tx)? != Some(expected) || read_link(tx)?.is_some() {
                    return Err(Rejection::Conflict.into());
                }
                let installed = installed(tx)?.ok_or(Rejection::Conflict)?;
                if installed.graph_revision != *graph_revision
                    || usize::try_from(installed.task_count).ok() != Some(tasks.len())
                    || Self::read_local_preview(tx)?.1.len() != tasks.len()
                {
                    return Err(Rejection::Conflict.into());
                }
                for (task, placement) in tasks.iter().zip(&placements) {
                    verify_pins(
                        tx,
                        task.invocation,
                        task.predecessors,
                        task.retry,
                        Some(placement),
                    )?;
                }
            } else {
                super::local_preview::require_fresh(tx)?;
                for (task, placement) in tasks.iter().zip(&placements) {
                    Self::prepare_bound_submission(
                        task.invocation,
                        Some(placement),
                        task.predecessors,
                        None,
                        None,
                        task.retry.map(placement::CompletionPin::PreviewRetry),
                    )?(tx, deployment)?;
                }
            }

            let mut policy = snapshot.clone();
            policy.workers.clear();
            let mut incarnations = BTreeMap::new();
            for (slot, facts) in &snapshot.workers {
                let incarnation = register_worker_in_transaction(tx, deployment, slot)?;
                policy.workers.insert(incarnation.clone(), facts.clone());
                incarnations.insert(slot.clone(), incarnation);
            }
            let revision = placement::activate_in_transaction(tx, deployment, expected, &policy)?;
            if expected.is_none() {
                tx.execute(
                    "INSERT INTO preview_placement VALUES (1, ?1, ?2, ?3)",
                    params![revision, graph_revision, tasks.len() as u32],
                )?;
            }
            Ok((revision, incarnations))
        })
    }

    /// Read the current installed placement revision without changing admission.
    /// An unconfigured preview reports `None`; a generic native placement
    /// policy is not an installed preview.
    pub fn local_preview_placement_revision(&self) -> Result<Option<i64>> {
        require(self.deployment.namespace == NAMESPACE)?;
        let tx = self.conn.unchecked_transaction()?;
        let revision = mode(&tx)?.map(|(_, revision)| revision);
        tx.commit()?;
        Ok(revision)
    }
}

pub(super) struct Installed {
    pub graph_revision: String,
    pub task_count: u32,
}

pub(super) fn installed(tx: &Connection) -> Result<Option<Installed>> {
    Ok(tx
        .query_row(
            "SELECT graph_revision, task_count FROM preview_placement WHERE singleton = 1",
            [],
            |r| {
                Ok(Installed {
                    graph_revision: r.get(0)?,
                    task_count: r.get(1)?,
                })
            },
        )
        .optional()?)
}

pub(super) fn mode(tx: &Connection) -> Result<Option<(Installed, i64)>> {
    match (installed(tx)?, placement::head(tx)?) {
        (None, None) => Ok(None),
        (Some(installed), Some(head)) if read_link(tx)?.is_none() => Ok(Some((installed, head))),
        _ => Err(CommandError::Format),
    }
}
