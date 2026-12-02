//! Closed-graph configuration for installed local scalar/control workers.

use super::*;

impl PostgresTasks {
    /// Atomically install a fresh bound DAG and policy, or replace the policy
    /// of the exact retained DAG by CAS. Worker keys in the proposal are
    /// logical slots; the accepted snapshot uses freshly registered process
    /// incarnations. Replacement affects only new admissions.
    ///
    /// `None` requires an empty, unlinked preview. `Some(revision)` requires
    /// the installed graph, retry policies and task bindings to match exactly.
    /// This command never converts an existing unconfigured or linked run.
    pub fn configure_local_preview(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        validate_preview_plan(tasks)?;
        let first = tasks[0].invocation;
        validate(
            ordinary_retry::preview_invocation(first) && first.output_contract == output_contract(),
        )?;
        validate(
            expected.is_none_or(|revision| revision > 0)
                && bindings.len() == tasks.len()
                && snapshot.tasks.len() == tasks.len()
                && snapshot
                    .workers
                    .iter()
                    .all(|(slot, facts)| slot == &facts.slot),
        )?;
        let bindings = tasks
            .iter()
            .map(|task| {
                let name = &task.invocation.id.task;
                let binding = bindings.get(name).ok_or(Rejection::Invalid)?;
                validate(binding.task == *name && snapshot.tasks.contains(name))?;
                Ok((name.clone(), binding.encode_for_submit()?))
            })
            .collect::<Result<BTreeMap<_, _>, Error>>()?;
        snapshot.encode_for_activation()?;

        self.command(|tx| {
            require_preview(tx, &self.deployment)?;
            let head = placement::lock_head_state(tx, true)?;
            if head.revision != expected
                || head.installed_preview != expected.is_some()
                || rerun_target::read_link(tx)?.is_some()
                || ordinary_object::exists(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            if expected.is_none() {
                require_empty_invocations(tx)?;
            }

            // Exclude concurrent inserts through generic submit paths while
            // checking the closed graph. Verify all retained pins before any
            // worker registration or head change. The reads take no row locks.
            lock_plan_table(tx)?;
            if expected.is_none() {
                require_empty_invocations(tx)?;
            } else {
                if read_tasks(tx, &self.deployment, None)?.len() != tasks.len() {
                    return Err(Rejection::Conflict.into());
                }
                for task in tasks {
                    ordinary_retry::verify_preview_pins(
                        tx,
                        task.invocation,
                        task.predecessors,
                        task.retry,
                        Some(bindings[&task.invocation.id.task].as_slice()),
                    )
                    .map_err(|error| match error {
                        Error::Rejected(Rejection::Stale) => Rejection::Conflict.into(),
                        other => other,
                    })?;
                }
            }

            let mut accepted = snapshot.clone();
            accepted.workers.clear();
            let mut incarnations = BTreeMap::new();
            for (slot, facts) in &snapshot.workers {
                let incarnation = register_worker_in(tx, &self.deployment, slot)?;
                accepted.workers.insert(incarnation.clone(), facts.clone());
                incarnations.insert(slot.clone(), incarnation);
            }
            let bytes = accepted.encode_for_activation()?;
            let revision = placement::publish_locked(
                tx,
                &self.deployment,
                head.revision,
                &accepted,
                &bytes,
                true,
            )?;
            if expected.is_none() {
                insert_plan(tx, tasks, &bindings)?;
            }
            Ok((revision, incarnations))
        })
    }

    /// Read the current configured revision, or `None` for a legacy preview.
    pub fn local_preview_placement_revision(&self) -> Result<Option<i64>, Error> {
        self.inspect_preview(|tx| placement::read_head_state(tx)?.preview_revision())
    }
}
