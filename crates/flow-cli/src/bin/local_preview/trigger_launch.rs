//! SQLite ordinary trigger tasks; schedule delivery remains separate.

#[path = "sensor_evaluation.rs"]
pub(crate) mod sensor;
#[path = "sensor_dispatch.rs"]
mod sensor_dispatch;

pub(crate) fn sensor_command(
    args: &[std::ffi::OsString],
) -> std::result::Result<serde_json::Value, flow_model::Error> {
    match args {
        [mode, profile, flag, python] if mode == "dispatch" && flag == "--python" => {
            sensor_dispatch::execute(Path::new(profile), Path::new(python))
        }
        [mode, profile] if mode == "requests" => sensor_dispatch::requests(Path::new(profile)),
        _ => sensor::command(args),
    }
}

pub(crate) use super::wire::Scalar;
use super::{
    AttemptResult, Entry, Error, Graph, Plan, Preparation, Result, WireValue, child, execute,
    failed_outcome, output_contract,
};
use flow_core::schedule::DailyCivilSchedule;
use flow_model::{
    identity::{blob_digest, is_event_id},
    native_task::{
        Completion, Deployment, Invocation, InvocationId, OutcomeStatus, Receipt, TaskCommands,
        trigger_run_id,
    },
    native_trigger::CatalogTaskCut,
    result_bundle::{ProposedOutcome, ResultBundle},
};
use flow_store::{native_task::SqliteTaskStore, schedule_wake::OccurrenceCommand};
use std::{collections::BTreeMap, path::Path, time::Instant};

pub(crate) const MAX_RETAINED_BYTES: usize = 1024;

/// Checked producer owned by the deployment, not by the trigger payload. Keep
/// the parsed code and resolved input values together with the cut.
pub(crate) struct PreparedRoot {
    plan: Plan,
    task: usize,
    retained: BTreeMap<String, Scalar>,
    cut: CatalogTaskCut,
}

impl PreparedRoot {
    #[cfg(test)]
    pub(crate) fn prepare(
        python: &Path,
        ordinary_plan: &[u8],
        task: &str,
        retained_inputs: &[u8],
    ) -> Result<Self> {
        let prepared = Self::parse(ordinary_plan, task, retained_inputs)?;
        prepared.verify_declarations(python)?;
        Ok(prepared)
    }

    pub(crate) fn parse(ordinary_plan: &[u8], task: &str, retained_inputs: &[u8]) -> Result<Self> {
        if retained_inputs.len() > MAX_RETAINED_BYTES {
            return Err(Error::Contract);
        }
        let plan = Plan::read(ordinary_plan)?;
        let graph = Graph::new(&plan)?;
        let selected = *graph.by_name.get(task).ok_or(Error::Contract)?;
        let entry = &graph.entries[selected];
        let retained: BTreeMap<String, Scalar> =
            serde_json::from_slice(retained_inputs).map_err(|_| Error::Contract)?;
        if plan.artifacts
            || plan.placement.is_some()
            || plan.repair_source.is_some()
            || plan.has_objects()
            || plan.has_deadlines()
            || plan.has_all_done()
            || plan.tasks.iter().any(|task| {
                task.retry.is_some() || !task.assets.is_empty() || !task.after.is_empty()
            })
            || entry.task.inputs.len() > 2
            || !retained.keys().eq(&entry.predecessors)
            || graph.entries.len() != retained.len() + 1
            || graph
                .entries
                .iter()
                .enumerate()
                .any(|(index, parent)| index != selected && !parent.predecessors.is_empty())
            // One canonical map, not an alternate encoding or duplicate keys.
            || serde_json::to_vec(&retained).map_err(|_| Error::Contract)? != retained_inputs
        {
            return Err(Error::Contract);
        }
        let mut input_pin = b"rustflow/daily-root/retained-inline/v1\0".to_vec();
        input_pin.extend_from_slice(retained_inputs);
        let cut = CatalogTaskCut {
            task: task.into(),
            definition: entry.invocation.definition.clone(),
            inputs: blob_digest(&input_pin),
            output_contract: output_contract(),
        };
        // `Graph` is topological; `Plan::tasks` has a different order.
        let task = plan
            .tasks
            .iter()
            .position(|entry| entry.name == task)
            .ok_or(Error::Contract)?;
        Ok(Self {
            plan,
            task,
            retained,
            cut,
        })
    }

    /// The evaluator and dispatcher must agree on which ordinary prepared
    /// roots can cross a sensor request.
    fn parse_sensor(ordinary_plan: &[u8], task: &str, retained_inputs: &[u8]) -> Result<Self> {
        let target = Self::parse(ordinary_plan, task, retained_inputs)?;
        if target.plan.monthly_window.is_some()
            || target.plan.requested_asset.is_some()
            || target.plan.requested_assets.is_some()
            || target.plan.completed_empty
            || target.plan.empty_asset.is_some()
            || !target.plan.codec_origins.is_empty()
            || target.plan.tasks.iter().any(|task| {
                task.loss_policy.is_some() || task.deferral.is_some() || task.subsettable
            })
        {
            return Err(Error::Contract);
        }
        Ok(target)
    }

    pub(crate) fn verify_declarations(&self, python: &Path) -> Result<()> {
        if !python.is_absolute() {
            return Err(Error::Contract);
        }
        child::verify_declarations(python, &self.plan)
    }

    pub(crate) fn catalog_cut(&self) -> &CatalogTaskCut {
        &self.cut
    }

    /// Check independently retained provision and native admission, never the
    /// ready list, current cursor or an operator's printed ID alone.
    pub(crate) fn resolve<'p>(
        &'p self,
        store: &SqliteTaskStore,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &OccurrenceCommand,
        offered: &InvocationId,
    ) -> Result<Option<ResolvedRoot<'p>>> {
        // Native namespaces can be valid task keys without being a valid
        // workspace for an ordinary ResultBundle. Refuse before claim.
        if store.deployment() != deployment
            || !is_event_id("workspace", &deployment.namespace)
            || self.catalog_cut() != schedule.target()
        {
            return Err(Error::Contract);
        }
        let run = trigger_run_id(
            &deployment.namespace,
            schedule.trigger(),
            &occurrence.occurrence().request.key,
        )
        .ok_or(Error::Contract)?;
        let invocation = self.cut.invocation(&run).ok_or(Error::Contract)?;
        if offered != &invocation.id {
            return Err(Error::Contract);
        }
        let Some(admitted) = occurrence
            .resolve_admission(store, schedule)
            .map_err(|_| Error::Native)?
        else {
            return Ok(None);
        };
        if admitted != invocation.id {
            return Err(Error::Native);
        }
        Ok(Some(ResolvedRoot {
            prepared: self,
            deployment: deployment.clone(),
            invocation,
        }))
    }
}

/// Resolution does not give dispatch authority; only the existing native
/// claim against this exact deployment and invocation can open the body.
pub(crate) struct ResolvedRoot<'p> {
    prepared: &'p PreparedRoot,
    deployment: Deployment,
    invocation: Invocation,
}

impl ResolvedRoot<'_> {
    pub(crate) fn prepare_attempt(
        &self,
        store: &mut SqliteTaskStore,
        worker: &str,
        python: &Path,
    ) -> Result<Option<PreparedAcceptance>> {
        if store.deployment() != &self.deployment || !python.is_absolute() {
            return Err(Error::Contract);
        }
        let started = Instant::now();
        let Some(claim) = store.claim(&self.invocation.id, worker, child::LEASE_MS)? else {
            return Ok(None);
        };
        if claim.fence.deployment != self.deployment
            || claim.fence.worker_incarnation != worker
            || claim.fence.epoch != 1
            || claim.invocation != self.invocation
            || !claim.predecessors.is_empty()
        {
            return Err(Error::Native);
        }
        let entry = Entry {
            task: &self.prepared.plan.tasks[self.prepared.task],
            source: &self.prepared.plan.source,
            invocation: self.invocation.clone(),
            // The native root has no edges. The checked ordinary bindings are
            // satisfied by the cut's retained scalar values, not fresh work.
            predecessors: vec![],
            retained: self
                .prepared
                .retained
                .iter()
                .map(|(name, value)| (name.clone(), WireValue::Scalar(*value)))
                .collect(),
            retained_objects: BTreeMap::new(),
        };
        let bundle = match execute(
            store,
            child::Launch::Direct(python),
            &entry,
            &claim,
            Preparation::Legacy(started),
            None,
            None,
        )? {
            AttemptResult::Finished(returned, None) => Some(
                ResultBundle::new(
                    &self.deployment.namespace,
                    ProposedOutcome::Succeeded {
                        returned: Some(returned),
                        outputs: vec![],
                        checks: vec![],
                    },
                )
                .map_err(|_| Error::Native)?,
            ),
            AttemptResult::Failed(None) => None,
            _ => return Err(Error::Child),
        };
        let completion = Completion {
            commit: format!("local:{}", claim.fence.attempt),
            fence: claim.fence,
            status: if bundle.is_some() {
                OutcomeStatus::Succeeded
            } else {
                OutcomeStatus::Failed
            },
            outcome: bundle
                .as_ref()
                .map_or_else(failed_outcome, ResultBundle::outcome_digest),
        };
        Ok(Some(PreparedAcceptance { completion, bundle }))
    }
}

/// Kept separate from dispatch so loss of an acceptance reply does not
/// discard the original envelope or send the caller back through claim.
pub(crate) struct PreparedAcceptance {
    completion: Completion,
    bundle: Option<ResultBundle>,
}

impl PreparedAcceptance {
    pub(crate) fn accept(&self, store: &mut SqliteTaskStore) -> Result<Receipt> {
        if store.deployment() != &self.completion.fence.deployment {
            return Err(Error::Contract);
        }
        // The preview finisher is tied to its reserved namespace, where
        // schedule registration is forbidden. Use the same native acceptance
        // commands with this deployment's workspace and original fence.
        let receipt = match &self.bundle {
            Some(bundle) => store.complete_bundle(&self.completion, bundle)?,
            None => store.complete(&self.completion)?,
        };
        if receipt.completion != self.completion {
            return Err(Error::Native);
        }
        Ok(receipt)
    }
}

#[cfg(test)]
#[path = "trigger_launch_fixture.rs"]
mod tests;
