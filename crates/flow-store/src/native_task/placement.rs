//! SQLite publication, snapshot inspection and transaction ordering for prebound placement.

use super::*;

pub(super) enum CompletionPin<'a> {
    Named(&'a flow_model::result_bundle::NamedReturnContract),
    NamedConsumer,
    NamedPreview(&'a flow_model::result_bundle::NamedReturnContract),
    #[cfg(target_os = "linux")]
    PlacedNamedPreview(&'a flow_model::result_bundle::NamedReturnContract),
    LateReport,
    #[cfg(target_os = "linux")]
    MappedAdmission,
    #[cfg(target_os = "linux")]
    PreviewRetry(RetryPolicy),
    #[cfg(target_os = "linux")]
    FreshPreview(Option<RetryPolicy>),
    #[cfg(target_os = "linux")]
    KeyedChild,
    #[cfg(target_os = "linux")]
    PreviewMaterialization(Option<RetryPolicy>),
    #[cfg(target_os = "linux")]
    MonthlyMaterialization,
    #[cfg(target_os = "linux")]
    PreviewMaterializationFollower,
    #[cfg(target_os = "linux")]
    PreviewLocalTextCheck,
    Once {
        gated: bool,
    },
    Capture(&'a str),
    Consumption(&'a str),
    Protected(&'a str),
    Combined {
        binding: &'a str,
        plan: &'a str,
    },
    ProtectedConsumption {
        binding: &'a str,
        contract: &'a str,
        intent: &'a str,
        gated_dispatch: bool,
        gated_recipe: Option<&'a str>,
    },
}
use flow_core::worker_policy::prebound::{
    PlacementCheckError, RetainedTaskCompatibility, check_accepted, check_claim_accepted,
};
pub use flow_core::worker_policy::prebound::{PlacementDenial, PolicySnapshot, TaskPlacement};
pub use flow_core::worker_policy::{RuntimeMismatch, RuntimeObservation, RuntimeRequirement};
use serde::Serialize;

/// Selectors for a task in a configured ordinary graph at one retained read cut.
/// Current workers are members of the head policy, regardless of task
/// compatibility or process liveness. Attempts retain their own policy revision.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct RetainedPlacementDiscovery {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub definition: String,
    pub placement_revision: i64,
    pub current_workers: Vec<PlacementWorkerSelector>,
    #[serde(flatten)]
    pub compatibility: RetainedTaskCompatibility,
    pub attempts: Vec<AdmittedPlacementSelector>,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct PlacementWorkerSelector {
    pub worker_incarnation: String,
    pub worker_slot: String,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct AdmittedPlacementSelector {
    pub attempt: String,
    pub attempt_epoch: i64,
    pub placement_revision: i64,
    #[serde(flatten)]
    pub worker: PlacementWorkerSelector,
}

/// The current placement policy's result for one exact retained pair.
/// This is not evidence of readiness, liveness, storage access, or dispatch authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetainedPlacementExplanation {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub definition: String,
    pub worker_incarnation: String,
    pub worker_slot: String,
    pub placement_revision: Option<i64>,
    pub policy: RetainedPlacementStatus,
    /// The binding's runtime requirement against the incarnation's retained
    /// observation, kept separate from the declared policy result.
    pub runtime: RuntimeCompatibility,
    /// The incarnation's launcher-measured runtime, if one was retained.
    pub observed_runtime: Option<RuntimeObservation>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RetainedPlacementStatus {
    /// No accepted policy to compare against; not evidence of support.
    Unconfigured,
    /// The retained binding matches the policy's accepted declarations.
    Compatible,
    Denied(PlacementDenial),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeCompatibility {
    /// The retained binding has no runtime requirement.
    NotRequired,
    /// Every required pin matches the incarnation's retained observation.
    Match(RuntimeRequirement),
    /// Unmet pins, including a missing observation. A claim refuses this pair.
    Mismatch(RuntimeRequirement, Vec<RuntimeMismatch>),
}

impl RuntimeCompatibility {
    /// Compare a retained binding with a retained observation from the same
    /// read snapshot. Malformed retained data is a format error, not a mismatch.
    pub fn evaluate(
        placement: Option<&[u8]>,
        observed: Option<&str>,
    ) -> std::result::Result<(Self, Option<RuntimeObservation>), PlacementCheckError> {
        use PlacementCheckError::InvalidStoredFacts;
        let observed = observed
            .map(RuntimeObservation::decode_retained)
            .transpose()
            .map_err(|_| InvalidStoredFacts)?;
        let required = placement
            .map(TaskPlacement::decode_retained)
            .transpose()?
            .and_then(|binding| binding.runtime);
        let result = match required {
            None => Self::NotRequired,
            Some(required) => match required.reasons(observed.as_ref()) {
                reasons if reasons.is_empty() => Self::Match(required),
                reasons => Self::Mismatch(required, reasons),
            },
        };
        Ok((result, observed))
    }
}

impl SqliteTaskStore {
    /// Discover exact selectors for one task in the installed ordinary policy
    /// and its admitted attempts, without consulting source or starting workers.
    pub fn discover_local_preview_placement(
        &self,
        task: &str,
    ) -> Result<Option<RetainedPlacementDiscovery>> {
        require(valid_key(task))?;
        Ok(self.discover_local_preview_placements(Some(task))?.pop())
    }

    /// Discover every task of the installed ordinary graph (or only `task`)
    /// from one read snapshot, in task-name order. An absent selected task
    /// returns an empty list. Callers can answer which tasks a registered
    /// worker may execute without mixing policy heads.
    pub fn discover_local_preview_placements(
        &self,
        task: Option<&str>,
    ) -> Result<Vec<RetainedPlacementDiscovery>> {
        use super::local_preview::{NAMESPACE, RUN};

        require(self.deployment.namespace == NAMESPACE && task.is_none_or(valid_key))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let (installed, head) = super::preview_placement::mode(&tx)?.ok_or(Rejection::Conflict)?;
        let (_, tasks, _) = Self::read_preview(&tx, Some((&self.deployment, None)), now(&tx)?)?;
        let mut selected = tasks
            .iter()
            .map(|row| row.name.as_str())
            .filter(|name| task.is_none_or(|task| task == *name))
            .collect::<Vec<_>>();
        selected.sort_unstable();
        selected.dedup();
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let (revision, bytes) = current_policy(&tx)?.ok_or(CommandError::Format)?;
        let snapshot = PolicySnapshot::decode_retained(&bytes).map_err(|_| CommandError::Format)?;
        if revision != head
            || snapshot.tasks.len() != tasks.len()
            || !tasks.iter().all(|row| snapshot.tasks.contains(&row.name))
        {
            return Err(CommandError::Format);
        }
        let mut observed = std::collections::BTreeMap::new();
        for worker_incarnation in snapshot.workers.keys() {
            if let Some(runtime) = registered_runtime(&tx, worker_incarnation)? {
                observed.insert(worker_incarnation.clone(), runtime);
            }
        }
        let current_workers = || {
            snapshot
                .workers
                .iter()
                .map(|(worker_incarnation, facts)| {
                    let worker_slot = registered_slot(&tx, &self.deployment, worker_incarnation)?;
                    if worker_slot != facts.slot {
                        return Err(CommandError::Format);
                    }
                    Ok(PlacementWorkerSelector {
                        worker_incarnation: worker_incarnation.clone(),
                        worker_slot,
                    })
                })
                .collect::<Result<Vec<_>>>()
        };
        let mut reports = Vec::with_capacity(selected.len());
        for task in selected {
            let id = InvocationId {
                run: RUN.into(),
                revision: installed.graph_revision.clone(),
                task: task.into(),
            };
            let stored = read_invocation(&tx, &id)?.ok_or(CommandError::Format)?;
            let compatibility = snapshot
                .discover_task(
                    task,
                    &stored.invocation.definition,
                    stored.placement.as_deref(),
                    &observed,
                )
                .map_err(|_| CommandError::Format)?;
            let attempts = {
                let mut stmt = tx.prepare(
                    "SELECT a.id, a.epoch, a.worker, a.deployment, p.revision, p.snapshot FROM attempt a
                     LEFT JOIN placement_policy p ON p.revision = a.placement_revision
                     WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3) ORDER BY a.epoch LIMIT ?4",
                )?;
                // The graph reader bounded the current epoch by the retry/deferral contract.
                let mut rows =
                    stmt.query(params![id.run, id.revision, id.task, stored.epoch + 1])?;
                let mut attempts = Vec::new();
                while let Some(row) = rows.next()? {
                    let attempt: String = row.get(0)?;
                    let attempt_epoch: i64 = row.get(1)?;
                    let worker_incarnation: String = row.get(2)?;
                    let deployment: String = row.get(3)?;
                    let revision: i64 = row.get(4)?;
                    if !valid_key(&attempt)
                        || !valid_key(&worker_incarnation)
                        || deployment != self.deployment.incarnation
                        || attempt_epoch != attempts.len() as i64 + 1
                        || attempt_epoch > stored.epoch
                        || !(1..=head).contains(&revision)
                    {
                        return Err(CommandError::Format);
                    }
                    let worker_slot = registered_slot(&tx, &self.deployment, &worker_incarnation)?;
                    let (_, policy) = evaluate_policy(
                        Some((revision, row.get(5)?)),
                        &stored.invocation,
                        stored.placement.as_deref(),
                        &worker_incarnation,
                        &worker_slot,
                    )?;
                    if policy != RetainedPlacementStatus::Compatible {
                        return Err(CommandError::Format);
                    }
                    attempts.push(AdmittedPlacementSelector {
                        attempt,
                        attempt_epoch,
                        placement_revision: revision,
                        worker: PlacementWorkerSelector {
                            worker_incarnation,
                            worker_slot,
                        },
                    });
                }
                attempts
            };
            if attempts.len() as i64 != stored.epoch {
                return Err(CommandError::Format);
            }
            reports.push(RetainedPlacementDiscovery {
                deployment: self.deployment.clone(),
                invocation: id,
                definition: stored.invocation.definition,
                placement_revision: head,
                current_workers: current_workers()?,
                compatibility,
                attempts,
            });
        }
        tx.commit()?;
        Ok(reports)
    }

    /// Inspect the current policy for one exact invocation and worker incarnation
    /// in the attached active deployment, in one read-only snapshot. A worker
    /// not registered in that deployment is stale, not a policy denial. With
    /// a valid registration, `None` means the invocation is absent.
    /// The result is advisory and does not describe a prior attempt's policy.
    pub fn explain_retained_placement(
        &self,
        id: &InvocationId,
        worker_incarnation: &str,
    ) -> Result<Option<RetainedPlacementExplanation>> {
        self.explain_placement(id, worker_incarnation, None)
    }

    /// Explain a configured attempt against its own retained policy.
    pub fn explain_admitted_placement(
        &self,
        id: &InvocationId,
        worker_incarnation: &str,
        epoch: i64,
    ) -> Result<Option<RetainedPlacementExplanation>> {
        require(epoch > 0)?;
        self.explain_placement(id, worker_incarnation, Some(epoch))
    }

    fn explain_placement(
        &self,
        id: &InvocationId,
        worker_incarnation: &str,
        epoch: Option<i64>,
    ) -> Result<Option<RetainedPlacementExplanation>> {
        require(id.is_valid() && valid_key(worker_incarnation))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let worker_slot = registered_slot(&tx, &self.deployment, worker_incarnation)?;
        let report = if let Some(stored) = read_invocation(&tx, id)? {
            let admitted = if let Some(epoch) = epoch {
                let row = tx
                    .query_row(
                        "SELECT p.revision, p.snapshot FROM attempt a
                     JOIN placement_policy p ON p.revision = a.placement_revision
                     WHERE (a.run, a.revision, a.task, a.epoch, a.worker, a.deployment)
                         = (?1, ?2, ?3, ?4, ?5, ?6)",
                        params![
                            id.run,
                            id.revision,
                            id.task,
                            epoch,
                            worker_incarnation,
                            self.deployment.incarnation
                        ],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                let Some(row) = row else {
                    return Ok(None);
                };
                Some(row)
            } else {
                current_policy(&tx)?
            };
            let (placement_revision, policy) = evaluate_policy(
                admitted,
                &stored.invocation,
                stored.placement.as_deref(),
                worker_incarnation,
                &worker_slot,
            )?;
            if epoch.is_some() && policy != RetainedPlacementStatus::Compatible {
                return Err(CommandError::Format);
            }
            let (runtime, observed_runtime) = RuntimeCompatibility::evaluate(
                stored.placement.as_deref(),
                registered_runtime_bytes(&tx, worker_incarnation)?.as_deref(),
            )
            .map_err(|_| CommandError::Format)?;
            // An admitted attempt passed the same runtime check at its claim.
            if epoch.is_some() && matches!(runtime, RuntimeCompatibility::Mismatch(..)) {
                return Err(CommandError::Format);
            }
            Some(RetainedPlacementExplanation {
                deployment: self.deployment.clone(),
                invocation: stored.invocation.id,
                definition: stored.invocation.definition,
                worker_incarnation: worker_incarnation.to_owned(),
                worker_slot,
                placement_revision,
                policy,
                runtime,
                observed_runtime,
            })
        } else {
            None
        };
        tx.commit()?;
        Ok(report)
    }

    /// Activate a generic prebound snapshot using compare-and-set on its head.
    /// `None` is allowed only for first activation; no API restores unconfigured mode.
    /// Installed preview placement must be replaced through `configure_local_preview`,
    /// which verifies the retained graph and registers fresh worker incarnations.
    pub fn activate_placement(
        &mut self,
        expected_revision: Option<i64>,
        snapshot: &PolicySnapshot,
    ) -> Result<i64> {
        require(
            expected_revision.is_none_or(|revision| revision > 0)
                && snapshot.offline_profiles.is_empty()
                && snapshot.registration_runtimes.is_empty(),
        )?;
        self.write(|tx, deployment| {
            #[cfg(target_os = "linux")]
            super::ordinary_deferral::refuse_present(tx)?;
            let installed: bool =
                tx.query_row("SELECT EXISTS (SELECT 1 FROM preview_placement)", [], |r| {
                    r.get(0)
                })?;
            #[cfg(target_os = "linux")]
            let installed = installed
                || super::preview_materialization::closed(tx)?
                || super::materialization::local_text_check::capture::present(
                    tx,
                    &deployment.namespace,
                )?
                || (deployment.namespace == super::local_preview::NAMESPACE
                    && super::preview_retry::has_extended_retry(tx)?);
            if installed || predecessors::closed_preview_graph(tx)? {
                return Err(Rejection::Conflict.into());
            }
            activate_in_transaction(tx, deployment, expected_revision, snapshot)
        })
    }

    /// Submit immutable definition placement metadata alongside prebound work.
    /// Neither a policy edit nor a duplicate submit can change the binding.
    pub fn submit_placed(
        &mut self,
        invocation: &Invocation,
        placement: &TaskPlacement,
    ) -> Result<()> {
        let bytes = placement.encode_for_submit()?;
        self.submit_bound(invocation, Some(&bytes), &[], None, None, None)
    }

    pub(super) fn submit_bound(
        &mut self,
        invocation: &Invocation,
        placement: Option<&[u8]>,
        predecessors: &[String],
        writes: Option<&flow_model::protected_admission::WriteSet>,
        output_contract: Option<&str>,
        pin: Option<CompletionPin<'_>>,
    ) -> Result<()> {
        self.write(Self::prepare_bound_submission(
            invocation,
            placement,
            predecessors,
            writes,
            output_contract,
            pin,
        )?)
    }

    /// Prepare the same row binding for a single submit or an enclosing batch.
    /// The returned operation must run inside the active native write transaction.
    pub(super) fn prepare_bound_submission<'a>(
        invocation: &'a Invocation,
        placement: Option<&'a [u8]>,
        predecessors: &[String],
        writes: Option<&'a flow_model::protected_admission::WriteSet>,
        output_contract: Option<&'a str>,
        pin: Option<CompletionPin<'a>>,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        Self::prepare_submission(
            invocation,
            placement,
            predecessors,
            writes,
            output_contract,
            pin,
            false,
            false,
            false,
        )
    }

    /// The ordered trigger caller must atomically retain the matching run
    /// and acknowledge its exact request around this submission.
    pub(super) fn prepare_ordered_sensor_submission<'a>(
        invocation: &'a Invocation,
        writes: &'a flow_model::protected_admission::WriteSet,
        pin: CompletionPin<'a>,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        require(matches!(&pin, CompletionPin::ProtectedConsumption {
            gated_dispatch: true, gated_recipe: Some(recipe), ..
        } if super::ordered_consumption::is_ordered_recipe(recipe)))?;
        Self::prepare_submission(
            invocation,
            None,
            &[],
            Some(writes),
            None,
            Some(pin),
            true,
            false,
            false,
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn prepare_scoped_sensor_submission<'a>(
        invocation: &'a Invocation,
        placement: &'a [u8],
        writes: &'a flow_model::protected_admission::WriteSet,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        Self::prepare_submission(
            invocation,
            Some(placement),
            &[],
            Some(writes),
            None,
            None,
            true,
            false,
            false,
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn prepare_campaign_stage_submission(
        invocation: &Invocation,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'_>> {
        Self::prepare_submission(invocation, None, &[], None, None, None, true, false, false)
    }

    /// One owner-authorized replacement fetch for a definitively failed day.
    #[cfg(target_os = "linux")]
    pub(super) fn prepare_campaign_repair_submission(
        invocation: &Invocation,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'_>> {
        Self::prepare_submission(invocation, None, &[], None, None, None, false, false, true)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn prepare_campaign_apply_submission<'a>(
        invocation: &'a Invocation,
        writes: &'a flow_model::protected_admission::WriteSet,
        pin: CompletionPin<'a>,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        require(matches!(
            pin,
            CompletionPin::ProtectedConsumption {
                gated_dispatch: true,
                gated_recipe: None,
                ..
            }
        ))?;
        Self::prepare_submission(
            invocation,
            None,
            &[],
            Some(writes),
            None,
            Some(pin),
            false,
            true,
            false,
        )
    }

    /// Format-77 transaction only, after the caller has checked fenced sensor
    /// acceptance and linked the exact original logical run in this writer.
    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn prepare_sensor_root_submission<'a>(
        invocation: &'a Invocation,
        placement: &'a [u8],
        writes: &'a flow_model::protected_admission::WriteSet,
        pin: CompletionPin<'a>,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        require(matches!(
            &pin,
            CompletionPin::ProtectedConsumption {
                gated_dispatch: true,
                gated_recipe: Some(_),
                ..
            }
        ))?;
        Self::prepare_submission(
            invocation,
            Some(placement),
            &[],
            Some(writes),
            None,
            Some(pin),
            true,
            false,
            false,
        )
    }

    #[allow(clippy::too_many_arguments, reason = "native submission route pins")]
    fn prepare_submission<'a>(
        invocation: &'a Invocation,
        placement: Option<&'a [u8]>,
        predecessors: &[String],
        writes: Option<&'a flow_model::protected_admission::WriteSet>,
        output_contract: Option<&'a str>,
        pin: Option<CompletionPin<'a>>,
        sensor_root: bool,
        campaign_apply: bool,
        campaign_repair: bool,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        require(
            invocation.is_valid()
                && invocation
                    .id
                    .run
                    .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
                    == sensor_root,
        )?;
        // Only a recorded deliberate repeat submits an ordinary once replacement.
        #[cfg(target_os = "linux")]
        require(
            invocation.id.run != super::preview_once::REPEAT_RUN
                && !invocation
                    .id
                    .run
                    .starts_with(super::scheduled_once::SCHEDULED_REPEAT_PREFIX),
        )?;
        #[cfg(target_os = "linux")]
        let keyed_child = matches!(pin, Some(CompletionPin::KeyedChild));
        #[cfg(not(target_os = "linux"))]
        let keyed_child = false;
        #[cfg(target_os = "linux")]
        require(
            (invocation.id.run == local_preview::RUN
                && invocation
                    .id
                    .task
                    .starts_with(super::keyed_children::TASK_PREFIX))
                == keyed_child,
        )?;
        #[cfg(target_os = "linux")]
        require(
            invocation
                .id
                .run
                .starts_with(super::backfill_campaign::APPLY_RUN_PREFIX)
                == campaign_apply,
        )?;
        #[cfg(target_os = "linux")]
        require(
            invocation
                .id
                .run
                .starts_with(super::backfill_campaign::REPAIR_RUN_PREFIX)
                == campaign_repair,
        )?;
        #[cfg(not(target_os = "linux"))]
        require(!campaign_apply && !campaign_repair)?;
        #[cfg(not(target_os = "linux"))]
        let origin_required = false;
        #[cfg(target_os = "linux")]
        let origin_required = {
            let mapped = matches!(pin, Some(CompletionPin::MappedAdmission));
            require(
                invocation
                    .id
                    .run
                    .starts_with(super::mapped_admission::RUN_PREFIX)
                    == mapped,
            )?;
            require(
                !mapped
                    || (placement.is_none()
                        && predecessors.is_empty()
                        && writes.is_some()
                        && output_contract.is_none()),
            )?;
            mapped
        };
        let late = matches!(pin, Some(CompletionPin::LateReport));
        require(late == super::late_report::is_pin(&invocation.output_contract))?;
        require(!checkpoint::scheduled_empty_contract(
            &invocation.output_contract,
        ))?;
        require(invocation.definition != checkpoint::scheduled_batch_definition())?;
        #[cfg(target_os = "linux")]
        require(
            invocation.definition != super::trigger::catalog::scheduled_sealed_json::definition(),
        )?;
        if late {
            require(
                coverage::standalone_output_id(&invocation.id)
                    && invocation.loss_policy == LossPolicy::Hold
                    && placement.is_none()
                    && predecessors.is_empty()
                    && writes.is_none()
                    && output_contract.is_none(),
            )?;
        }
        #[cfg(target_os = "linux")]
        require(
            (invocation.id.run == super::preview_materialization::RUN)
                == matches!(
                    pin,
                    Some(
                        CompletionPin::PreviewMaterialization(_)
                            | CompletionPin::PreviewMaterializationFollower
                    )
                ),
        )?;
        #[cfg(target_os = "linux")]
        require(
            (invocation.id.run == super::preview_materialization::monthly::RUN)
                == matches!(pin, Some(CompletionPin::MonthlyMaterialization)),
        )?;
        #[cfg(target_os = "linux")]
        require(
            (invocation.id.run == super::materialization::local_text_check::PREVIEW_CHECK_RUN)
                == matches!(pin, Some(CompletionPin::PreviewLocalTextCheck)),
        )?;
        let predecessors =
            canonical_predecessors(&invocation.id, predecessors).ok_or(Rejection::Invalid)?;
        let keys = serde_json::to_string(&predecessors).map_err(|_| Rejection::Invalid)?;
        let named_pin = match &pin {
            Some(CompletionPin::Named(contract)) => Some((*contract, false, false)),
            Some(CompletionPin::NamedPreview(contract)) => Some((*contract, true, false)),
            #[cfg(target_os = "linux")]
            Some(CompletionPin::PlacedNamedPreview(contract)) => Some((*contract, true, true)),
            _ => None,
        };
        let named = if let Some((contract, preview, placed)) = named_pin {
            require(
                (invocation.id.run == super::named_returns::LOCAL_RUN) == preview
                    && super::named_return_evidence::matches_invocation(contract, invocation)
                    && placement.is_some() == placed
                    && (!placed || !origin_required)
                    && predecessors.is_empty()
                    && writes.is_none()
                    && output_contract.is_none(),
            )?;
            Some(contract.canonical_bytes())
        } else {
            None
        };
        let named_consumer = matches!(&pin, Some(CompletionPin::NamedConsumer));
        #[cfg(target_os = "linux")]
        let ordered_sensor = sensor_root
            && matches!(&pin, Some(CompletionPin::ProtectedConsumption {
            gated_dispatch: true, gated_recipe: Some(recipe), ..
        }) if super::ordered_consumption::is_ordered_recipe(recipe));
        let once_only = matches!(&pin, Some(CompletionPin::Once { .. }));
        let combined_plan = match &pin {
            Some(CompletionPin::Combined { plan, .. }) => Some(*plan),
            _ => None,
        };
        let retry: Option<RetryPolicy> = match &pin {
            #[cfg(target_os = "linux")]
            Some(CompletionPin::PreviewRetry(retry)) => Some(*retry),
            #[cfg(target_os = "linux")]
            Some(CompletionPin::FreshPreview(retry)) => *retry,
            #[cfg(target_os = "linux")]
            Some(CompletionPin::PreviewMaterialization(retry)) => *retry,
            _ => None,
        };
        #[cfg(target_os = "linux")]
        let fresh_preview = matches!(pin, Some(CompletionPin::FreshPreview(_)));
        let (
            capture_contract,
            consumption_contract,
            protected_binding,
            consumption_intent,
            gated_dispatch,
            gated_recipe,
        ) = match pin {
            Some(CompletionPin::Capture(pin)) => (Some(pin), None, None, None, false, None),
            Some(CompletionPin::Consumption(pin)) => (None, Some(pin), None, None, false, None),
            Some(CompletionPin::Protected(binding)) => {
                (None, None, Some(binding), None, false, None)
            }
            Some(CompletionPin::Combined { binding, .. }) => {
                (None, None, Some(binding), None, true, None)
            }
            Some(CompletionPin::ProtectedConsumption {
                binding,
                contract,
                intent,
                gated_dispatch,
                gated_recipe,
            }) => (
                None,
                Some(contract),
                Some(binding),
                Some(intent),
                gated_dispatch,
                gated_recipe,
            ),
            Some(CompletionPin::Once { gated }) => (None, None, None, None, gated, None),
            #[cfg(target_os = "linux")]
            Some(CompletionPin::MappedAdmission) => (None, None, None, None, false, None),
            #[cfg(target_os = "linux")]
            Some(
                CompletionPin::PreviewRetry(_)
                | CompletionPin::FreshPreview(_)
                | CompletionPin::KeyedChild
                | CompletionPin::PreviewMaterialization(_)
                | CompletionPin::MonthlyMaterialization
                | CompletionPin::PreviewMaterializationFollower
                | CompletionPin::PreviewLocalTextCheck
                | CompletionPin::PlacedNamedPreview(_),
            ) => (None, None, None, None, false, None),
            Some(
                CompletionPin::LateReport
                | CompletionPin::Named(_)
                | CompletionPin::NamedPreview(_)
                | CompletionPin::NamedConsumer,
            )
            | None => (None, None, None, None, false, None),
        };
        Ok(move |tx: &Connection, deployment: &Deployment| {
            #[cfg(target_os = "linux")]
            if !ordered_sensor
                && super::materialization::local_text_check::capture::present(
                    tx,
                    &deployment.namespace,
                )?
                && invocation.id.run != super::materialization::local_text_check::PREVIEW_CHECK_RUN
            {
                return Err(Rejection::Conflict.into());
            }
            #[cfg(target_os = "linux")]
            if deployment.namespace == super::local_preview::NAMESPACE
                && super::preview_materialization::closed(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            #[cfg(target_os = "linux")]
            if super::preview_materialization::monthly::exists(tx)? {
                return Err(Rejection::Conflict.into());
            }
            if !named_consumer && !keyed_child && predecessors::closed_preview_graph(tx)? {
                // Only the fresh whole-plan transaction may finish inserting
                // its declared graph after the first retry-safe row closes it.
                #[cfg(target_os = "linux")]
                let inserting_loss_plan =
                    fresh_preview && super::local_preview::loss_recovery_graph(tx)?;
                #[cfg(not(target_os = "linux"))]
                let inserting_loss_plan = false;
                if !inserting_loss_plan {
                    return Err(Rejection::Conflict.into());
                }
            }
            #[cfg(target_os = "linux")]
            if !fresh_preview
                && deployment.namespace == super::local_preview::NAMESPACE
                && invocation.id.run == super::local_preview::RUN
                && invocation.loss_policy == LossPolicy::RetrySafe
            {
                return Err(Rejection::Conflict.into());
            }
            if let Some(writes) = writes {
                require(
                    writes.namespace().as_str() == deployment.namespace
                        && !writes.scopes().is_empty()
                        && invocation.loss_policy == LossPolicy::Hold,
                )?;
            }
            let id = &invocation.id;
            #[cfg(target_os = "linux")]
            super::trigger::catalog::scheduled_sealed_json::require_manual_slot(tx, id)?;
            if let Some(stored) = read_invocation(tx, id)? {
                return if !super::executable_origin::guarded(tx, id)?
                    && &stored.invocation == invocation
                    && stored.placement.as_deref() == placement
                    && stored.predecessors == keys
                    && stored.retry == retry
                    && super::named_returns::read_raw(tx, id)?.as_deref() == named
                    && write_scope::matches_declaration(tx, id, writes)?
                    && coverage::read_contract(tx, id)?.as_deref() == output_contract
                    && checkpoint::read_contract(tx, id)?.as_deref() == capture_contract
                    && consumption::read_contract(tx, id)?.as_deref() == consumption_contract
                    && protected::read_binding(tx, id)?.as_deref() == protected_binding
                    && consumption::read_intent(tx, id)?.as_deref() == consumption_intent
                    && consumption::read_gated_recipe(tx, id)?.as_deref() == gated_recipe
                    && consumption::read_combined_plan(tx, id)?.as_deref() == combined_plan
                    && once::route(tx, id)? == once_only
                    && protected::gated_route(tx, id)? == gated_dispatch
                {
                    Ok(())
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            #[cfg(target_os = "linux")]
            if !fresh_preview
                && deployment.namespace == super::local_preview::NAMESPACE
                && super::preview_retry::has_extended_retry(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            if !predecessors.is_empty() {
                let found: i64 = tx.query_row(
                    "SELECT count(*) FROM invocation WHERE run = ?1 AND revision = ?2
                    AND task IN (SELECT value FROM json_each(?3))",
                    params![id.run, id.revision, keys],
                    |r| r.get(0),
                )?;
                require(found == predecessors.len() as i64)?;
            }
            if tx.execute("INSERT INTO invocation (run, revision, task, definition, inputs, output_contract, retry_safe, placement, predecessors, scope_count, required_outputs, capture_contract, consumption_contract, protected_binding, protected_consumption, gated_dispatch, gated_recipe, once_only, combined_plan, retry_delay_ms, retry_max, retry_exponential, named_returns, named_only, origin_required)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25)", params![id.run, id.revision, id.task, invocation.definition,
                 invocation.inputs, invocation.output_contract, invocation.loss_policy == LossPolicy::RetrySafe, placement, keys,
                 writes.map_or(0, |w| w.scopes().len() as i64), output_contract, capture_contract, consumption_contract, protected_binding, consumption_intent, gated_dispatch, gated_recipe, once_only, combined_plan,
                 retry.map(|policy| policy.delay_ms), retry.map(|policy| policy.max_retries),
                 retry.map(|policy| policy.backoff == RetryBackoff::Exponential), named, named.is_some(), origin_required])? != 1 {
                return Err(CommandError::Format);
            }
            if let Some(writes) = writes {
                write_scope::declare(tx, id, writes)?;
            }
            Ok(())
        })
    }
}

pub(super) fn head(tx: &Connection) -> Result<Option<i64>> {
    Ok(
        tx.query_row("SELECT max(revision) FROM placement_policy", [], |r| {
            r.get(0)
        })?,
    )
}

pub(super) fn activate_in_transaction(
    tx: &Connection,
    deployment: &Deployment,
    expected: Option<i64>,
    snapshot: &PolicySnapshot,
) -> Result<i64> {
    let bytes = snapshot.encode_for_activation()?;
    if head(tx)? != expected {
        return Err(Rejection::Conflict.into());
    }
    for (incarnation, worker) in &snapshot.workers {
        require(registered_slot(tx, deployment, incarnation)? == worker.slot)?;
    }
    let revision = expected
        .unwrap_or(0)
        .checked_add(1)
        .ok_or(CommandError::Format)?;
    tx.execute(
        "INSERT INTO placement_policy (revision, snapshot) VALUES (?1, ?2)",
        params![revision, bytes],
    )?;
    Ok(revision)
}

pub(super) fn registered_slot(
    tx: &Connection,
    deployment: &Deployment,
    incarnation: &str,
) -> Result<String> {
    let slot: String = tx
        .query_row(
            "SELECT logical_id FROM worker WHERE incarnation = ?1 AND deployment = ?2",
            params![incarnation, deployment.incarnation],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Rejection::Stale)?;
    if !valid_key(&slot) {
        return Err(CommandError::Format);
    }
    Ok(slot)
}

/// Claim-time placement: the current accepted declarations and the binding's
/// runtime requirement against the claimant's retained observation, both read
/// in the caller's claim transaction before any admission mutation.
pub(super) fn check_claim(
    tx: &Connection,
    invocation: &Invocation,
    placement: Option<&[u8]>,
    incarnation: &str,
    slot: &str,
) -> Result<Option<i64>> {
    let observed = registered_runtime_bytes(tx, incarnation)?;
    let Some((revision, bytes)) = current_policy(tx)? else {
        // Unconfigured mode has no declarations, but a bound requirement still holds.
        let reasons =
            flow_core::worker_policy::prebound::check_runtime(placement, observed.as_deref())
                .map_err(|_| CommandError::Format)?;
        if !reasons.is_empty() {
            return Err(CommandError::PlacementDenied(
                PlacementDenial::Incompatible(reasons),
            ));
        }
        return Ok(None);
    };
    match check_claim_accepted(
        &bytes,
        placement,
        &invocation.definition,
        incarnation,
        slot,
        observed.as_deref(),
    ) {
        Ok(()) => Ok(Some(revision)),
        Err(PlacementCheckError::Denied(reason)) => Err(CommandError::PlacementDenied(reason)),
        Err(PlacementCheckError::InvalidStoredFacts) => Err(CommandError::Format),
    }
}

/// The retained runtime observation bytes of one registered incarnation.
fn registered_runtime_bytes(tx: &Connection, incarnation: &str) -> Result<Option<String>> {
    Ok(tx
        .query_row(
            "SELECT runtime FROM worker WHERE incarnation = ?1",
            [incarnation],
            |r| r.get(0),
        )
        .optional()?
        .flatten())
}

fn registered_runtime(tx: &Connection, incarnation: &str) -> Result<Option<RuntimeObservation>> {
    registered_runtime_bytes(tx, incarnation)?
        .map(|bytes| RuntimeObservation::decode_retained(&bytes).map_err(|_| CommandError::Format))
        .transpose()
}

fn current_policy(tx: &Connection) -> Result<Option<(i64, Vec<u8>)>> {
    Ok(tx
        .query_row(
            "SELECT revision, snapshot FROM placement_policy ORDER BY revision DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?)
}

fn evaluate_policy(
    current: Option<(i64, Vec<u8>)>,
    invocation: &Invocation,
    placement: Option<&[u8]>,
    incarnation: &str,
    slot: &str,
) -> Result<(Option<i64>, RetainedPlacementStatus)> {
    let Some((revision, bytes)) = current else {
        return Ok((None, RetainedPlacementStatus::Unconfigured));
    };
    let status = match check_accepted(&bytes, placement, &invocation.definition, incarnation, slot)
    {
        Ok(()) => RetainedPlacementStatus::Compatible,
        Err(PlacementCheckError::Denied(reason)) => RetainedPlacementStatus::Denied(reason),
        Err(PlacementCheckError::InvalidStoredFacts) => return Err(CommandError::Format),
    };
    Ok((Some(revision), status))
}
