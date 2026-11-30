//! Read-only selection planning from an ordinary preview run.

use super::{
    local_preview::{
        MAX_TASKS, PreviewRerun, PreviewRerunError, PreviewRerunTask, PreviewRetained, TaskState,
        artifact_output_contract, preview_artifact,
    },
    preview_rerun_target::read_link,
    preview_retry::{validate_request, verify_pins},
    *,
};
use flow_model::{
    preview_submission::{PreviewSubmission, validate_preview_plan},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

impl SqliteTaskStore {
    /// Verify the complete source plan and pin only the exact selected work and
    /// its omitted direct predecessors. This is not a continuation or a grant
    /// of authority; it never changes the source and never opens a target.
    pub fn prepare_local_preview_rerun(
        &self,
        source: &[PreviewSubmission<'_>],
        selected: &[String],
    ) -> std::result::Result<PreviewRerun, PreviewRerunError> {
        self.prepare_local_preview_rerun_with_selection(source, selected, false, false)
    }

    /// Plan from one verified source snapshot. Optionally include all descendants
    /// of the explicit selection, then recursively include predecessors that
    /// lack accepted success. An omitted success must pin exact retained evidence;
    /// malformed evidence is an error, not a reason to rerun. Upstream additions
    /// do not seed another downstream pass. The result lists tasks in source
    /// topological order and rejects any selected task that is neither accepted
    /// nor permanently failure-blocked and never attempted. The source remains
    /// unchanged. The returned plan has no repair pin. Retained artifacts pin
    /// metadata only: the caller must verify required bytes before target creation.
    /// Prior artifact successes of selected tasks are pinned only as history;
    /// their old bytes are not inputs to the new target.
    pub fn prepare_local_preview_rerun_with_selection(
        &self,
        source: &[PreviewSubmission<'_>],
        selected: &[String],
        include_downstream: bool,
        include_upstream: bool,
    ) -> std::result::Result<PreviewRerun, PreviewRerunError> {
        validate_preview_plan(source).map_err(|_| PreviewRerunError::Mismatch)?;
        // The validated source is nonempty and shares a single output contract.
        let artifacts = source[0].invocation.output_contract == artifact_output_contract();
        for task in source {
            validate_request(&self.deployment, task.invocation, task.retry)
                .map_err(|_| PreviewRerunError::Mismatch)?;
        }

        let tx = self
            .conn
            .unchecked_transaction()
            .map_err(CommandError::from)?;
        require_active(&tx, &self.deployment)?;
        if read_link(&tx)?.is_some() {
            return Err(PreviewRerunError::LinkedSource);
        }
        let (count, placed): (u32, bool) = tx
            .query_row(
                "SELECT (SELECT count(*) FROM (SELECT 1 FROM invocation LIMIT ?1)),
                        EXISTS (SELECT 1 FROM placement_policy)",
                [MAX_TASKS + 1],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(CommandError::from)?;
        if placed || count as usize != source.len() {
            return Err(PreviewRerunError::Mismatch);
        }
        for task in source {
            verify_pins(&tx, task.invocation, task.predecessors, task.retry).map_err(|error| {
                match error {
                    CommandError::Rejected(Rejection::Stale | Rejection::Conflict) => {
                        PreviewRerunError::Mismatch
                    }
                    error => error.into(),
                }
            })?;
        }
        let (revision, snapshots) = Self::read_local_preview(&tx)?;
        let parent_revision = revision.ok_or(CommandError::Format)?;
        let states: BTreeMap<_, _> = snapshots
            .iter()
            .map(|task| (task.name.as_str(), &task.state))
            .collect();

        if selected.is_empty() || selected.len() > source.len() {
            return Err(PreviewRerunError::InvalidSelection);
        }
        let mut names: BTreeSet<_> = selected.iter().map(String::as_str).collect();
        if names.len() != selected.len() || !names.iter().all(|name| states.contains_key(name)) {
            return Err(PreviewRerunError::InvalidSelection);
        }

        // The verified plan is topological and contains both data and control
        // predecessors. A forward pass reaches all descendants of the seeds.
        if include_downstream {
            for task in source {
                if task
                    .predecessors
                    .iter()
                    .any(|key| names.contains(key.as_str()))
                {
                    names.insert(task.invocation.id.task.as_str());
                }
            }
        }
        // In reverse order, each added predecessor will be visited in turn.
        // Accepted successes stop expansion here; the manifest below pins them
        // in the same transaction and propagates any error rather than rerunning.
        if include_upstream {
            for task in source.iter().rev() {
                if names.contains(task.invocation.id.task.as_str()) {
                    for key in task.predecessors {
                        let state = states.get(key.as_str()).ok_or(CommandError::Format)?;
                        if !matches!(state, TaskState::Succeeded { .. }) {
                            names.insert(key.as_str());
                        }
                    }
                }
            }
        }

        // A queued invocation can participate only if at least one required
        // success can never arrive in this revision. Propagate that proof only
        // through never-attempted queued nodes, not cancellation or uncertainty.
        let mut failures_or_blocked = BTreeSet::new();
        for task in source {
            let name = task.invocation.id.task.as_str();
            let state = states.get(name).ok_or(CommandError::Format)?;
            let blocked = matches!(state, TaskState::Queued)
                && task
                    .predecessors
                    .iter()
                    .any(|key| failures_or_blocked.contains(key.as_str()));
            if blocked || matches!(state, TaskState::Failed { .. }) {
                failures_or_blocked.insert(name);
            }
            if names.contains(name)
                && !blocked
                && !matches!(
                    state,
                    TaskState::Failed { .. } | TaskState::Succeeded { .. }
                )
            {
                return Err(PreviewRerunError::Uncertain(name.into()));
            }
        }

        let mut tasks = Vec::with_capacity(names.len());
        let mut recomputed = BTreeMap::new();
        for task in source {
            let name = &task.invocation.id.task;
            if !names.contains(name.as_str()) {
                continue;
            }
            if let Some(TaskState::Succeeded { bundle, .. }) = states.get(name.as_str())
                && preview_artifact(bundle).is_some()
            {
                recomputed.insert(name.clone(), pin_success(&tx, &task.invocation.id, bundle)?);
            }
            let mut predecessors = Vec::new();
            let mut retained = BTreeMap::new();
            for key in task.predecessors {
                if names.contains(key.as_str()) {
                    predecessors.push(key.clone());
                } else {
                    let Some(TaskState::Succeeded { bundle, .. }) = states.get(key.as_str()) else {
                        return Err(PreviewRerunError::MissingSuccess(key.clone()));
                    };
                    let original = InvocationId {
                        run: task.invocation.id.run.clone(),
                        revision: parent_revision.clone(),
                        task: key.clone(),
                    };
                    retained.insert(key.clone(), pin_success(&tx, &original, bundle)?);
                }
            }
            tasks.push(PreviewRerunTask {
                name: name.clone(),
                source_inputs: task.invocation.inputs.clone(),
                predecessors,
                retry: task.retry,
                retained,
            });
        }
        tx.commit().map_err(CommandError::from)?;
        Ok(PreviewRerun {
            parent: self.deployment.clone(),
            parent_revision,
            tasks,
            repair: None,
            artifacts,
            recomputed,
        })
    }
}

fn pin_success(
    tx: &Connection,
    id: &InvocationId,
    bundle: &ResultBundle,
) -> Result<PreviewRetained> {
    // The preview snapshot already validated the native receipt, including the
    // full invocation ID, and matched the canonical bundle to its digest.
    // Read the exact same accepted epoch here to retain the receipt identity.
    let (commit, outcome): (String, String) = tx
        .query_row(
            "SELECT a.commit_id, a.digest FROM accepted a
             JOIN invocation i USING (run, revision, task, epoch)
             WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3)
               AND a.succeeded = 1 AND a.captured = 0 AND a.consumption IS NULL",
            params![id.run, id.revision, id.task],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    let ProposedOutcome::Succeeded { returned, .. } = bundle.proposal() else {
        return Err(CommandError::Format);
    };
    let value = match returned {
        Some(ReturnValue::Null) => Value::Null,
        Some(ReturnValue::Bool(value)) => Value::Bool(*value),
        Some(ReturnValue::Integer(value)) => Value::from(*value),
        Some(ReturnValue::Artifact(_)) => preview_artifact(bundle)
            .ok_or(CommandError::Format)?
            .to_value(),
        _ => return Err(CommandError::Format),
    };
    Ok(PreviewRetained {
        commit,
        outcome,
        value,
    })
}

#[cfg(test)]
mod tests;
