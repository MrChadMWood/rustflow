//! Read-only selection planning from an ordinary PostgreSQL preview.

use super::*;
use flow_model::{
    ordinary_object::ObjectPlan,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::PreviewOnceScopes;
use flow_store::native_task::{
    CommandError,
    local_preview::{PreviewRerun, PreviewRerunError, PreviewRetained, plan_preview_rerun},
};
use serde_json::Value;
use std::collections::BTreeMap;

impl PostgresTasks {
    /// Plan an explicit selection against the complete exact source DAG. This
    /// pins omitted predecessor results and prior selected artifact successes
    /// without changing the source or opening a target. Artifact pins contain
    /// metadata only. This wrapper does not expand the selection.
    pub fn prepare_local_preview_rerun(
        &self,
        tasks: &[PreviewSubmission<'_>],
        selected: &[String],
    ) -> Result<PreviewRerun, Error> {
        self.prepare_local_preview_rerun_with_selection(tasks, selected, false, false)
    }

    /// Plan a rerun with optional downstream and upstream
    /// expansion, using one read-only snapshot of the exact unlinked source DAG.
    pub fn prepare_local_preview_rerun_with_selection(
        &self,
        tasks: &[PreviewSubmission<'_>],
        selected: &[String],
        include_downstream: bool,
        include_upstream: bool,
    ) -> Result<PreviewRerun, Error> {
        self.prepare_local_preview_selection(
            tasks,
            selected,
            include_downstream,
            include_upstream,
            None,
        )
    }

    /// Select from an exact unconfigured scalar, local-byte, or tagged local
    /// JSON plan. The object descriptor must match the whole original graph.
    pub fn prepare_local_preview_selection(
        &self,
        tasks: &[PreviewSubmission<'_>],
        selected: &[String],
        include_downstream: bool,
        include_upstream: bool,
        objects: Option<&ObjectPlan>,
    ) -> Result<PreviewRerun, Error> {
        self.selection_inner(
            tasks,
            selected,
            include_downstream,
            include_upstream,
            objects,
            None,
        )
    }

    /// Select from an exact unconfigured scalar plan with declared once-only
    /// scopes, comparing every exact declaration. A selection that would
    /// execute a once task again, directly or through expansion, is refused
    /// before any target exists; unrelated tasks read its accepted value.
    pub fn prepare_local_preview_once_selection(
        &self,
        tasks: &[PreviewSubmission<'_>],
        selected: &[String],
        include_downstream: bool,
        include_upstream: bool,
        once: &PreviewOnceScopes,
    ) -> Result<PreviewRerun, Error> {
        validate_preview_plan(tasks)?;
        local_preview::validate_once_plan(
            &self.deployment,
            tasks,
            &BTreeMap::new(),
            None,
            &Default::default(),
            once,
        )?;
        self.selection_inner(
            tasks,
            selected,
            include_downstream,
            include_upstream,
            None,
            Some(once),
        )
    }

    fn selection_inner(
        &self,
        tasks: &[PreviewSubmission<'_>],
        selected: &[String],
        include_downstream: bool,
        include_upstream: bool,
        objects: Option<&ObjectPlan>,
        once: Option<&PreviewOnceScopes>,
    ) -> Result<PreviewRerun, Error> {
        validate_preview_plan(tasks)?;
        let first = tasks[0].invocation;

        self.inspect_preview(|tx| {
            if rerun_target::read_link(tx)?.is_some() {
                return Err(PreviewRerunError::LinkedSource.into());
            }
            if placement::read_head(tx)?.is_some()
                || ordinary_deferral::has_evidence(tx)?
                || stock_named::read(tx, &self.deployment)?.is_some()
                || predecessors::has_controls(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            let retained = if let Some(objects) = objects {
                // Object graphs with any classified retry are not linked
                // sources, as on SQLite.
                if tasks.iter().any(|task| task.retry.is_some()) {
                    return Err(Rejection::Conflict.into());
                }
                let pins = ordinary_object::ObjectPlanPins::local_json(
                    &self.deployment,
                    tasks,
                    objects,
                    ManagedObjectStorage::LocalCas,
                )?;
                Some(pins.read_retained(tx)?)
            } else {
                validate(ordinary_retry::preview_invocation(first))?;
                if ordinary_object::exists(tx)? {
                    return Err(Rejection::Conflict.into());
                }
                None
            };
            // A linked rerun cannot carry ordinary asset tasks.
            if ordinary_assets::present(tx)? {
                return Err(Rejection::Conflict.into());
            }
            let supplied = ordinary_inputs::read(tx, &self.deployment, retained.as_ref())?;
            let snapshots = read_tasks_with_objects(tx, &self.deployment, None, retained.as_ref())?;
            if snapshots.len() != tasks.len() {
                return Err(PreviewRerunError::Mismatch.into());
            }
            for task in tasks {
                match once.and_then(|once| once.get(&task.invocation.id.task)) {
                    Some(writes) => local_preview::verify_once_pins(tx, task, writes),
                    None => ordinary_retry::verify_preview_pins(
                        tx,
                        task.invocation,
                        task.predecessors,
                        task.retry,
                        None,
                    ),
                }
                .map_err(|error| match error {
                    Error::Rejected(Rejection::Stale | Rejection::Conflict) => {
                        PreviewRerunError::Mismatch.into()
                    }
                    error => error,
                })?;
            }

            let mut link = plan_preview_rerun(
                &self.deployment,
                &first.id.revision,
                tasks,
                &snapshots,
                selected,
                include_downstream,
                include_upstream,
                objects,
                |id, bundle| pin_success(tx, id, bundle, objects.is_some()),
            )?;
            if objects.is_some()
                && let Some((_, bindings)) = supplied
            {
                link.capture_supplied_inputs(bindings, |commit| -> Result<_, Error> {
                    let row = tx.query_opt(LOOKUP, &[&commit])?.ok_or(Error::Invariant)?;
                    Ok(receipt(row, NAMESPACE).completion)
                })?;
            }
            // Undeclared once tasks were refused by the exact pins above.
            if let Some(task) = link
                .tasks
                .iter()
                .find(|task| once.is_some_and(|once| once.contains_key(&task.name)))
            {
                return Err(PreviewRerunError::OnceOnly(task.name.clone()).into());
            }
            link.validate().map_err(PreviewRerunError::from)?;
            Ok(link)
        })
    }
}

impl From<PreviewRerunError> for Error {
    fn from(error: PreviewRerunError) -> Self {
        match error {
            PreviewRerunError::Native(CommandError::Rejected(reason)) => reason.into(),
            PreviewRerunError::Native(_) => Self::Invariant,
            reason => Self::PreviewSelection(reason),
        }
    }
}

fn pin_success(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
    bundle: &ResultBundle,
    objects: bool,
) -> Result<PreviewRetained, Error> {
    // read_tasks verified the bundle and ordinary acceptance in this same
    // repeatable-read snapshot. Resolve the receipt for that exact current epoch.
    let row = tx
        .query_opt(
            "SELECT a.commit_id, a.outcome FROM flow_native_v1.acceptance a
             JOIN flow_native_v1.invocation i USING (run, revision, task)
             JOIN flow_native_v1.attempt t USING (run, revision, task, epoch)
             WHERE (a.run, a.revision, a.task) = ($1, $2, $3) AND a.attempt = t.id
               AND a.succeeded AND a.bundled AND NOT a.captured AND NOT a.reconciled
               AND a.consumption IS NULL",
            &params(id),
        )?
        .ok_or(Error::Invariant)?;
    let commit: String = row.try_get(0)?;
    let outcome: String = row.try_get(1)?;
    if !valid_key(&commit) || outcome != bundle.outcome_digest() {
        return Err(Error::Invariant);
    }
    let ProposedOutcome::Succeeded { returned, .. } = bundle.proposal() else {
        return Err(Error::Invariant);
    };
    let value = match returned {
        Some(ReturnValue::Null) => Value::Null,
        Some(ReturnValue::Bool(value)) => Value::Bool(*value),
        Some(ReturnValue::Integer(value)) => Value::from(*value),
        Some(ReturnValue::Artifact(_)) => {
            let reference = if objects {
                bundle::local_return(bundle)
            } else {
                preview_artifact(bundle)
            };
            reference.ok_or(Error::Invariant)?.to_value()
        }
        _ => return Err(Error::Invariant),
    };
    Ok(PreviewRetained {
        commit,
        outcome,
        value,
    })
}
