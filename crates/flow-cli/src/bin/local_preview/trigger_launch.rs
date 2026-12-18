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

use super::wire::ONCE_OCCURRENCE_TOKEN;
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
    once_recovery::OnceRecoveryRequest,
    protected_admission::{StableKey, WriteScope, WriteSet},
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
        let plan = Plan::read_scheduled_root(ordinary_plan)?;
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
                .any(|(index, parent)| {
                    index != selected
                        && (!parent.predecessors.is_empty() || parent.task.once.is_some())
                })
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
            || target.plan.has_once()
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

    /// Whether the root declares once-only scopes.
    pub(crate) fn has_once(&self) -> bool {
        self.plan.tasks[self.task].once.is_some()
    }

    /// The complete once scopes of this root for one occurrence period on
    /// the schedule clock, with the occurrence token substituted.
    pub(crate) fn once_writes(&self, namespace: &str, period: i64) -> Result<Option<WriteSet>> {
        let Some(declared) = &self.plan.tasks[self.task].once else {
            return Ok(None);
        };
        let key = |value: &str| StableKey::new(value).map_err(|_| Error::Contract);
        let period = period.to_string();
        let scopes = declared
            .iter()
            .map(|scope| {
                Ok(WriteScope::Asset {
                    asset: key(&scope.asset)?,
                    partition: scope
                        .partition
                        .as_deref()
                        .map(|partition| key(&partition.replace(ONCE_OCCURRENCE_TOKEN, &period)))
                        .transpose()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let writes = WriteSet::new(key(namespace)?, &scopes).map_err(|_| Error::Contract)?;
        // Substitution must not merge or nest the declared scopes.
        flow_model::once_admission::OnceAdmission::for_writes(&writes)
            .map_err(|_| Error::Contract)?;
        Ok(Some(writes))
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
        let period = schedule
            .occurrence_period(&occurrence.occurrence().request.key)
            .map_err(|_| Error::Contract)?;
        Ok(Some(ResolvedRoot {
            prepared: self,
            deployment: deployment.clone(),
            once: self.once_writes(&deployment.namespace, period)?,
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
    /// The occurrence's resolved once scopes, bound before the first claim.
    once: Option<WriteSet>,
}

impl ResolvedRoot<'_> {
    pub(crate) fn once_writes(&self) -> Option<&WriteSet> {
        self.once.as_ref()
    }

    /// Cancel this never-claimed root before dispatch when another
    /// invocation already retains its resolved once scope. Only the native
    /// transaction decides; a root without once scopes cannot use this.
    pub(crate) fn cancel_once_conflict(
        &self,
        store: &mut SqliteTaskStore,
    ) -> std::result::Result<
        flow_store::native_task::ScheduledOnceScope,
        flow_store::native_task::CommandError,
    > {
        use flow_model::native_task::Rejection;
        let writes = self.once.as_ref().ok_or(Rejection::Invalid)?;
        if store.deployment() != &self.deployment {
            return Err(Rejection::Conflict.into());
        }
        // Binding grants nothing and is an exact replay when already bound.
        store.bind_scheduled_once(&self.invocation, writes)?;
        store.cancel_scheduled_once_conflict(&self.invocation, writes)
    }

    pub(crate) fn prepare_attempt(
        &self,
        store: &mut SqliteTaskStore,
        worker: &str,
        python: &Path,
    ) -> Result<Option<PreparedAcceptance>> {
        if store.deployment() != &self.deployment || !python.is_absolute() {
            return Err(Error::Contract);
        }
        if let Some(writes) = &self.once {
            // The binding grants nothing: the claim below still checks every
            // retained once guard and write reservation atomically.
            store.bind_scheduled_once(&self.invocation, writes)?;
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
        self.run_body(store, python, &claim, &claim.fence, started)
            .map(Some)
    }

    /// Run the one recorded deliberate repeat of this held once root through
    /// its native fence: reserve the recorded replacement, take a fresh gate
    /// grant, run the original's body on its pinned inputs and prepare the
    /// result on the replacement fence. Native acceptance makes the original
    /// adopt that result. No reservation or no grant means nothing ran.
    pub(crate) fn prepare_repeat(
        &self,
        store: &mut SqliteTaskStore,
        worker: &str,
        python: &Path,
        decision: &OnceRecoveryRequest,
    ) -> Result<Option<PreparedAcceptance>> {
        if store.deployment() != &self.deployment
            || !python.is_absolute()
            || self.once.is_none()
            || decision.original.summary.invocation != self.invocation.id
        {
            return Err(Error::Contract);
        }
        let started = Instant::now();
        let Some(fence) = store.reserve_once_recovery(decision, worker, child::LEASE_MS)? else {
            return Ok(None);
        };
        if fence.invocation != decision.replacement
            || fence.deployment != self.deployment
            || fence.epoch != 1
        {
            return Err(Error::Native);
        }
        if !store.authorize_gated_dispatch(&fence)? {
            // No grant: nothing may run. The reservation stays held.
            return Ok(None);
        }
        let lease_until_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Native)?
            .as_millis() as i64
            + i64::from(child::LEASE_MS);
        // Inputs and the child launch use the original's exact root; only
        // acceptance uses the replacement's fence.
        let input_claim = flow_model::native_task::Admission {
            fence: flow_model::native_task::Fence {
                invocation: self.invocation.id.clone(),
                ..fence.clone()
            },
            invocation: self.invocation.clone(),
            lease_until_ms,
            predecessors: vec![],
        };
        self.run_body(store, python, &input_claim, &fence, started)
            .map(Some)
    }

    fn run_body(
        &self,
        store: &mut SqliteTaskStore,
        python: &Path,
        claim: &flow_model::native_task::Admission,
        fence: &flow_model::native_task::Fence,
        started: Instant,
    ) -> Result<PreparedAcceptance> {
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
            claim,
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
            commit: format!("local:{}", fence.attempt),
            fence: fence.clone(),
            status: if bundle.is_some() {
                OutcomeStatus::Succeeded
            } else {
                OutcomeStatus::Failed
            },
            outcome: bundle
                .as_ref()
                .map_or_else(failed_outcome, ResultBundle::outcome_digest),
        };
        Ok(PreparedAcceptance { completion, bundle })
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
