//! Read-only selection planning from an ordinary preview run.

use super::{
    local_preview::{
        MAX_PLAN_TASKS, OrdinaryInputBindings, PreviewLinkedInputs, PreviewRerun,
        PreviewRerunError, PreviewRerunTask, PreviewRetained, TaskSnapshot, TaskState,
        artifact_output_contract,
    },
    preview_rerun_target::read_link,
    preview_retry::{validate_request, verify_pins_once},
    *,
};
use flow_model::{
    ordinary_object::ObjectPlan,
    preview_submission::{PreviewSubmission, validate_preview_plan},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

mod named;
pub use named::StockNamedRerunSource;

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
        self.prepare_local_preview_selection(
            source,
            selected,
            include_downstream,
            include_upstream,
            None,
        )
    }

    pub fn prepare_local_preview_selection(
        &self,
        source: &[PreviewSubmission<'_>],
        selected: &[String],
        include_downstream: bool,
        include_upstream: bool,
        objects: Option<&ObjectPlan>,
    ) -> std::result::Result<PreviewRerun, PreviewRerunError> {
        self.selection_inner(
            source,
            selected,
            include_downstream,
            include_upstream,
            objects,
            None,
        )
    }

    /// Plan a rerun from an ordinary graph with declared once-only scopes. A
    /// selection, including any expansion, that would execute a once-only task
    /// again is refused before a target exists: its admission is retained in
    /// the source and a fresh target cannot bypass it. Other tasks may rerun
    /// and read the once task's accepted value.
    pub fn prepare_local_preview_once_selection(
        &self,
        source: &[PreviewSubmission<'_>],
        selected: &[String],
        include_downstream: bool,
        include_upstream: bool,
        once: &super::preview_once::PreviewOnceScopes,
    ) -> std::result::Result<PreviewRerun, PreviewRerunError> {
        super::preview_once::validate(&self.deployment, source, once)?;
        self.selection_inner(
            source,
            selected,
            include_downstream,
            include_upstream,
            None,
            Some(once),
        )
    }

    fn selection_inner(
        &self,
        source: &[PreviewSubmission<'_>],
        selected: &[String],
        include_downstream: bool,
        include_upstream: bool,
        objects: Option<&ObjectPlan>,
        once: Option<&super::preview_once::PreviewOnceScopes>,
    ) -> std::result::Result<PreviewRerun, PreviewRerunError> {
        validate_preview_plan(source).map_err(|_| PreviewRerunError::Mismatch)?;
        if let Some(objects) = objects {
            // A retried source pins only the receipt of its accepted epoch;
            // earlier failed epochs are never retained inputs.
            if !objects.uses_builtin_codecs() {
                return Err(PreviewRerunError::Mismatch);
            }
            super::ordinary_object::validate_request(&self.deployment, source, objects, None)
                .map_err(|_| PreviewRerunError::Mismatch)?;
        } else {
            for task in source {
                validate_request(&self.deployment, task.invocation, task.retry)
                    .map_err(|_| PreviewRerunError::Mismatch)?;
            }
        }

        let tx = self
            .conn
            .unchecked_transaction()
            .map_err(CommandError::from)?;
        require_active(&tx, &self.deployment)?;
        if super::keyed_children::present(&tx)? {
            return Err(PreviewRerunError::Mismatch);
        }
        if read_link(&tx)?.is_some() {
            return Err(PreviewRerunError::LinkedSource);
        }
        let (count, placed): (u32, bool) = tx
            .query_row(
                "SELECT (SELECT count(*) FROM (SELECT 1 FROM invocation WHERE run <> ?2 LIMIT ?1)),
                        EXISTS (SELECT 1 FROM placement_policy)",
                params![MAX_PLAN_TASKS + 1, super::preview_once::REPEAT_RUN],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(CommandError::from)?;
        let retained = super::ordinary_object::read(&tx)?;
        if retained.as_ref().map(|plan| &plan.objects) != objects
            || placed
            || count as usize != source.len()
            || predecessors::deadline_graph(&tx).map_err(PreviewRerunError::from)?
            || (objects.is_none()
                && super::preview_retry::has_extended_retry(&tx)
                    .map_err(PreviewRerunError::from)?)
        {
            return Err(PreviewRerunError::Mismatch);
        }
        for task in source {
            verify_pins_once(
                &tx,
                task.invocation,
                task.predecessors,
                task.retry,
                None,
                once,
            )
            .map_err(|error| match error {
                CommandError::Rejected(Rejection::Stale | Rejection::Conflict) => {
                    PreviewRerunError::Mismatch
                }
                error => error.into(),
            })?;
        }
        let read = Self::read_preview_with_inputs(&tx, None, now(&tx)?)?;
        let parent_revision = read.revision.ok_or(CommandError::Format)?;
        let mut plan = plan_preview_rerun(
            &self.deployment,
            &parent_revision,
            source,
            &read.tasks,
            selected,
            include_downstream,
            include_upstream,
            objects,
            |id, bundle| pin_success(&tx, id, bundle).map_err(PreviewRerunError::from),
        )?;
        if let Some(bindings) = read.inputs {
            plan.capture_supplied_inputs(
                bindings,
                |commit| -> std::result::Result<_, PreviewRerunError> {
                    Ok(lookup(&tx, &self.deployment.namespace, commit)?
                        .ok_or(CommandError::Format)?
                        .completion)
                },
            )?;
        } else if objects.is_some_and(|plan| !plan.is_builtin_json()) {
            return Err(PreviewRerunError::Mismatch);
        }
        if let Some(task) = plan.tasks.iter().find(|task| {
            super::preview_once::is_preview_once(
                &tx,
                &InvocationId {
                    run: super::local_preview::RUN.into(),
                    revision: parent_revision.clone(),
                    task: task.name.clone(),
                },
            )
            .unwrap_or(true)
        }) {
            return Err(PreviewRerunError::OnceOnly(task.name.clone()));
        }
        plan.validate()?;
        tx.commit().map_err(CommandError::from)?;
        Ok(plan)
    }
}

/// Build a selected rerun manifest from an already validated source plan and snapshot.
///
/// The adapter must verify that `source` is the complete topological plan for
/// `parent_revision`, that `snapshots` is its validated projection, and that
/// `pin_success` reads the exact accepted receipt and value in that same snapshot.
/// Pinning errors propagate without treating the success as missing or rerunning it.
/// The manifest has no repair pin and grants no authority. Artifact pins are
/// metadata only; recomputed artifact successes are history, not target inputs.
#[allow(clippy::too_many_arguments)]
pub fn plan_preview_rerun<E: From<PreviewRerunError>>(
    parent: &Deployment,
    parent_revision: &str,
    source: &[PreviewSubmission<'_>],
    snapshots: &[TaskSnapshot],
    selected: &[String],
    include_downstream: bool,
    include_upstream: bool,
    objects: Option<&ObjectPlan>,
    mut pin_success: impl FnMut(&InvocationId, &ResultBundle) -> std::result::Result<PreviewRetained, E>,
) -> std::result::Result<PreviewRerun, E> {
    if snapshots.iter().any(|task| {
        task.terminal_rule.is_some()
            || objects.is_none()
                && matches!(
                    task.state,
                    TaskState::ObjectSucceeded { .. } | TaskState::ObjectFailed { .. }
                )
    }) || (objects.is_none()
        && source
            .iter()
            .any(|task| task.retry.is_some_and(|policy| policy.is_extended())))
    {
        return Err(PreviewRerunError::Mismatch.into());
    }
    let states: BTreeMap<_, _> = snapshots
        .iter()
        .map(|task| (task.name.as_str(), &task.state))
        .collect();

    if selected.is_empty() || selected.len() > source.len() {
        return Err(PreviewRerunError::InvalidSelection.into());
    }
    let mut names: BTreeSet<_> = selected.iter().map(String::as_str).collect();
    if names.len() != selected.len() || !names.iter().all(|name| states.contains_key(name)) {
        return Err(PreviewRerunError::InvalidSelection.into());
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
    // in the same snapshot and propagates any error rather than rerunning.
    if include_upstream {
        for task in source.iter().rev() {
            if names.contains(task.invocation.id.task.as_str()) {
                for key in task.predecessors {
                    let state = states
                        .get(key.as_str())
                        .ok_or(PreviewRerunError::Native(CommandError::Format))?;
                    if success(state).is_none() {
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
        let state = states
            .get(name)
            .ok_or(PreviewRerunError::Native(CommandError::Format))?;
        let blocked = matches!(state, TaskState::Queued)
            && task
                .predecessors
                .iter()
                .any(|key| failures_or_blocked.contains(key.as_str()));
        let failed = matches!(
            state,
            TaskState::Failed { .. } | TaskState::ObjectFailed { .. }
        );
        if blocked || failed {
            failures_or_blocked.insert(name);
        }
        if names.contains(name) && !blocked && !failed && success(state).is_none() {
            return Err(PreviewRerunError::Uncertain(name.into()).into());
        }
    }

    let mut tasks = Vec::with_capacity(names.len());
    let mut recomputed = BTreeMap::new();
    for task in source {
        let name = &task.invocation.id.task;
        if !names.contains(name.as_str()) {
            continue;
        }
        if let Some(bundle) = success(states[name.as_str()])
            && super::bundle::artifact_return(bundle).is_some()
        {
            recomputed.insert(name.clone(), pin_success(&task.invocation.id, bundle)?);
        }
        let mut predecessors = Vec::new();
        let mut retained = BTreeMap::new();
        for key in task.predecessors {
            if names.contains(key.as_str()) {
                predecessors.push(key.clone());
            } else {
                let Some(bundle) = states.get(key.as_str()).and_then(|state| success(state)) else {
                    return Err(PreviewRerunError::MissingSuccess(key.clone()).into());
                };
                let original = InvocationId {
                    run: task.invocation.id.run.clone(),
                    revision: parent_revision.to_owned(),
                    task: key.clone(),
                };
                retained.insert(key.clone(), pin_success(&original, bundle)?);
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
    // The validated source is nonempty and shares a single output contract.
    let artifacts = source[0].invocation.output_contract == artifact_output_contract();
    Ok(PreviewRerun {
        parent: parent.clone(),
        parent_revision: parent_revision.to_owned(),
        tasks,
        repair: None,
        artifacts,
        recomputed,
        asset_selection: None,
        objects: objects.cloned(),
        supplied_inputs: None,
        named_input: None,
    })
}

impl PreviewRerun {
    /// Retain the verified named bindings and exact parent receipts from the
    /// same snapshot used for planning. This adds no execution authority.
    pub fn capture_supplied_inputs<E: From<PreviewRerunError>>(
        &mut self,
        mut parent_bindings: OrdinaryInputBindings,
        mut receipt: impl FnMut(&str) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<(), E> {
        let mut bindings = OrdinaryInputBindings::new();
        let mut parent_receipts = BTreeMap::new();
        for task in &self.tasks {
            let inputs = parent_bindings
                .remove(&task.name)
                .ok_or_else(|| PreviewRerunError::from(CommandError::Format))?;
            for name in inputs.values() {
                if let Some(retained) = task.retained.get(name) {
                    parent_receipts.insert(name.clone(), receipt(&retained.commit)?);
                }
            }
            bindings.insert(task.name.clone(), inputs);
        }
        self.supplied_inputs = Some(PreviewLinkedInputs {
            bindings,
            parent_receipts,
            owned_capture: None,
        });
        Ok(())
    }
}

fn success(state: &TaskState) -> Option<&ResultBundle> {
    match state {
        TaskState::Succeeded { bundle, .. } | TaskState::ObjectSucceeded { bundle, .. } => {
            Some(bundle)
        }
        _ => None,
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
        Some(ReturnValue::Artifact(_)) => super::bundle::artifact_return(bundle)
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
