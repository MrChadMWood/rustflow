//! One installed Linux producer: one or two selected outputs in standalone
//! mode, or all required outputs with optional prerequisites and scalar
//! control-only followers.
//! Only the artifact-input graph allows its exact prerequisite to return a
//! bounded local artifact.
//! A standalone single-output producer can instead pin completed-empty
//! coverage with no CAS, return value or checks.
//! A standalone two-output producer can pin one empty slot and one local
//! artifact slot, with one atomic acceptance for both.
//! The database is create-only; no worker can resume it. A failed or lost
//! producer attempt retains its reservation. SQL and CAS are not one transaction:
//! durable bytes left by a failed acceptance are not materializations.
use super::*;
use flow_model::artifact_ref::ArtifactRef;
use flow_model::protected_admission::WriteSet;
use flow_model::result_bundle::{Coverage, NativeMaterialization, ResultBundle};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        local_preview::{
            MAX_ARTIFACT_BYTES, NAMESPACE, failed_outcome, preview_artifact,
            valid_preview_asset_key,
        },
        preview_materialization::{
            DependentScalarPlan, InstalledMaterializationGraphPlan, MaterializationGraphPlan,
            PreviewCompletedEmptyEvidence, PreviewMaterialization, PreviewMaterializationDag,
            PreviewMaterializationReport, PreviewMaterializationSelection,
            PreviewMixedOutputRecords, PreviewSuppliedInput, RetainedMaterializationDag,
            preview_outputs, report_materializations,
        },
    },
};
use std::{collections::BTreeMap, time::Instant};

pub(super) use flow_store::native_task::preview_materialization::RUN;

fn require_fresh(client: &mut impl postgres::GenericClient) -> Result<(), Error> {
    let fresh = client
        .query_one(
            "SELECT pg_catalog.current_setting('server_version_num')::int >= 160000
            AND pg_catalog.to_regnamespace('flow_native_v1') IS NULL
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                  AND n.nspname !~ '^pg_(temp|toast_temp)_[0-9]+$')",
            &[],
        )?
        .try_get::<_, bool>(0)?;
    if !fresh {
        return Err(Error::UnsupportedFormat);
    }
    Ok(())
}

impl PostgresTasks {
    /// Read-only preflight before preparing the local artifact store.
    /// Initialization repeats the same check inside its write transaction.
    pub fn require_fresh_preview_materialization(client: &mut Client) -> Result<(), Error> {
        require_fresh(client)
    }

    /// Atomically initialize a standalone producer with all required outputs
    /// or one or two selected outputs, exact single-output completed-empty
    /// coverage, or a two-output mixed batch. Uses a fresh, precreated
    /// dedicated PostgreSQL 16+ database. No CAS I/O.
    pub fn initialize_preview_materialization(
        client: Client,
        plan: &PreviewMaterialization,
    ) -> Result<Self, Error> {
        Self::initialize_materialization_graph(client, plan, None, None, None)
            .map(|(store, _)| store)
    }

    /// Initialize a standalone all-required batch of 2–4 outputs with an
    /// immutable one-retry fixed-delay policy. Only a classified staging error
    /// recorded on the live fence spends it; a later claim after the delay
    /// takes a new attempt and fence under the original reservation.
    pub fn initialize_preview_materialization_with_retry(
        client: Client,
        plan: &PreviewMaterialization,
        retry: RetryPolicy,
    ) -> Result<Self, Error> {
        Self::initialize_materialization_graph(client, plan, None, None, Some(retry))
            .map(|(store, _)| store)
    }

    /// Atomically initialize one standalone all-required producer bound to a
    /// fresh placement policy. The producer is one indivisible task whose
    /// binding covers every output. The snapshot names logical slots, which
    /// this transaction registers as fresh worker incarnations before
    /// activating revision 1; native claim then enforces it and a denied
    /// worker takes no attempt. Returns the revision and incarnations.
    /// No replacement, selection, mixed, completed-empty or graph route.
    pub fn initialize_placed_preview_materialization(
        client: Client,
        plan: &PreviewMaterialization,
        binding: &TaskPlacement,
        snapshot: &PolicySnapshot,
    ) -> Result<(Self, i64, BTreeMap<String, String>), Error> {
        Self::initialize_placed_preview_materialization_with(client, plan, binding, snapshot, None)
    }

    /// The placed standalone batch with the staging retry policy of
    /// [`Self::initialize_preview_materialization_with_retry`].
    pub fn initialize_placed_preview_materialization_with_retry(
        client: Client,
        plan: &PreviewMaterialization,
        binding: &TaskPlacement,
        snapshot: &PolicySnapshot,
        retry: RetryPolicy,
    ) -> Result<(Self, i64, BTreeMap<String, String>), Error> {
        Self::initialize_placed_preview_materialization_with(
            client,
            plan,
            binding,
            snapshot,
            Some(retry),
        )
    }

    fn initialize_placed_preview_materialization_with(
        client: Client,
        plan: &PreviewMaterialization,
        binding: &TaskPlacement,
        snapshot: &PolicySnapshot,
        retry: Option<RetryPolicy>,
    ) -> Result<(Self, i64, BTreeMap<String, String>), Error> {
        let id = &plan.invocation.id;
        validate(
            !plan.is_completed_empty()
                && plan.selection().is_none()
                && plan.mixed_empty_asset().is_none()
                && binding.task == id.task
                && snapshot.tasks.len() == 1
                && snapshot.tasks.contains(&id.task)
                && snapshot
                    .workers
                    .iter()
                    .all(|(slot, facts)| slot == &facts.slot),
        )?;
        snapshot.verify_offline_definitions(&plan.invocation.definition)?;
        let bytes = binding.encode_for_submit()?;
        let (store, placed) = Self::initialize_materialization_graph(
            client,
            plan,
            None,
            Some((&bytes, snapshot)),
            retry,
        )?;
        let (revision, incarnations) = placed.ok_or(Error::Invariant)?;
        Ok((store, revision, incarnations))
    }

    /// Atomically install one required-output producer and up to three
    /// control-only followers into a fresh dedicated PostgreSQL 16+ database.
    pub fn initialize_preview_materialization_dag(
        client: Client,
        plan: &PreviewMaterialization,
        followers: &[(String, Vec<String>)],
    ) -> Result<Self, Error> {
        let dag =
            PreviewMaterializationDag::new(plan, followers).map_err(|_| Rejection::Invalid)?;
        Self::initialize_materialization_graph(
            client,
            plan,
            Some(InstalledMaterializationGraphPlan::Shared(
                MaterializationGraphPlan::Shared(RetainedMaterializationDag::Root(dag)),
            )),
            None,
            None,
        )
        .map(|(store, _)| store)
    }

    /// Atomically install a scalar prerequisite, a required-output producer
    /// gated on its committed success, and up to two control-only followers.
    /// Requires a fresh dedicated PostgreSQL 16+ database. No CAS I/O.
    pub fn initialize_preview_gated_materialization_dag(
        client: Client,
        plan: &PreviewMaterialization,
        prerequisite: &str,
        followers: &[(String, Vec<String>)],
    ) -> Result<Self, Error> {
        let dag = RetainedMaterializationDag::gated(plan, prerequisite, followers)
            .map_err(|_| Rejection::Invalid)?;
        Self::initialize_materialization_graph(
            client,
            plan,
            Some(InstalledMaterializationGraphPlan::Shared(
                MaterializationGraphPlan::Shared(dag),
            )),
            None,
            None,
        )
        .map(|(store, _)| store)
    }

    /// Atomically install a required-output producer gated on one exact scalar or
    /// bounded local artifact return, and up to two control-only followers.
    /// Requires a fresh dedicated PostgreSQL 16+ database. No CAS I/O; the
    /// runner must verify the admitted prerequisite receipt and any local bytes
    /// before dispatching the producer.
    pub fn initialize_preview_artifact_input_materialization_dag(
        client: Client,
        plan: &PreviewMaterialization,
        prerequisite: &str,
        followers: &[(String, Vec<String>)],
    ) -> Result<Self, Error> {
        let dag = MaterializationGraphPlan::artifact_input(plan, prerequisite, followers)
            .map_err(|_| Rejection::Invalid)?;
        Self::initialize_materialization_graph(
            client,
            plan,
            Some(InstalledMaterializationGraphPlan::Shared(dag)),
            None,
            None,
        )
        .map(|(store, _)| store)
    }

    /// Atomically install two scalar roots, a producer gated on both exact
    /// committed scalar receipts, and up to one control-only follower.
    /// Requires a fresh dedicated PostgreSQL 16+ database. No CAS I/O.
    pub fn initialize_preview_two_scalar_materialization_dag(
        client: Client,
        plan: &PreviewMaterialization,
        roots: &[String],
        followers: &[(String, Vec<String>)],
    ) -> Result<Self, Error> {
        let dag = InstalledMaterializationGraphPlan::two_scalar(plan, roots, followers)
            .map_err(|_| Rejection::Invalid)?;
        Self::initialize_materialization_graph(client, plan, Some(dag), None, None)
            .map(|(store, _)| store)
    }

    /// Atomically install the single required asset and its two named scalar
    /// inputs on a fresh dedicated PostgreSQL 16+ database.
    pub fn initialize_preview_dependent_scalar_materialization_dag(
        client: Client,
        plan: &PreviewMaterialization,
        chain: DependentScalarPlan,
    ) -> Result<Self, Error> {
        let dag = InstalledMaterializationGraphPlan::dependent(plan, chain)
            .map_err(|_| Rejection::Invalid)?;
        Self::initialize_materialization_graph(client, plan, Some(dag), None, None)
            .map(|(store, _)| store)
    }

    #[allow(clippy::type_complexity, reason = "private initialization result")]
    fn initialize_materialization_graph(
        mut client: Client,
        plan: &PreviewMaterialization,
        dag: Option<InstalledMaterializationGraphPlan>,
        placed: Option<(&[u8], &PolicySnapshot)>,
        retry: Option<RetryPolicy>,
    ) -> Result<(Self, Option<(i64, BTreeMap<String, String>)>), Error> {
        validate(retry.is_none_or(|policy| dag.is_none() && plan.supports_staging_retry(policy)))?;
        validate(
            (dag.is_none() && placed.is_none())
                || (!plan.is_completed_empty()
                    && plan.selection().is_none()
                    && plan.mixed_empty_asset().is_none()
                    && (dag.is_none() || placed.is_none())),
        )?;
        let id = &plan.invocation.id;
        let expected = if plan.is_completed_empty() {
            PreviewMaterialization::new_completed_empty(&id.task, &id.revision, plan.asset())
                .map_err(|_| Rejection::Invalid)?
        } else if let Some(empty_asset) = plan.mixed_empty_asset() {
            PreviewMaterialization::new_mixed(&id.task, &id.revision, plan.assets(), empty_asset)
                .map_err(|_| Rejection::Invalid)?
        } else if let Some(selection) = plan.selection() {
            reconstruct_subset(id, selection).ok_or(Rejection::Invalid)?
        } else {
            PreviewMaterialization::new_batch(&id.task, &id.revision, plan.assets())
                .map_err(|_| Rejection::Invalid)?
        };
        validate(plan.invocation == expected.invocation)?;
        let (writes, contract) = output_pin(&expected)?;
        let canonical = match (expected.selection(), dag.as_ref()) {
            (Some(selection), None) => Some(canonical_selection(selection)?),
            (None, Some(dag)) => Some(dag.canonical().map_err(|_| Error::Invariant)?),
            (None, None) if expected.is_completed_empty() => {
                Some(canonical_completed_empty(expected.asset())?)
            }
            (None, None) if let Some(empty_asset) = expected.mixed_empty_asset() => {
                Some(canonical_mixed(expected.assets(), empty_asset)?)
            }
            (None, None) => None,
            (Some(_), Some(_)) => return Err(Error::Invariant),
        };
        let producer_after = dag
            .as_ref()
            .map_or(&[][..], InstalledMaterializationGraphPlan::producer_after);
        let producer = match &dag {
            Some(dag) => dag
                .producer_invocation(&expected)
                .map_err(|_| Error::Invariant)?,
            None => expected.invocation.clone(),
        };
        let mut tx = transaction(&mut client)?;
        require_fresh(&mut tx)?;
        let deployment = Deployment {
            namespace: NAMESPACE.into(),
            incarnation: tx
                .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])?
                .try_get(0)?,
        };
        Self::initialize_schema(&mut tx, &deployment)?;
        tx.batch_execute(include_str!("preview_materialization.sql"))?;
        if let Some(dag) = &dag {
            for (invocation, after) in dag
                .prerequisite_bindings(&expected)
                .map_err(|_| Error::Invariant)?
            {
                submit_ordinary(&mut tx, &invocation, after)?;
            }
        }
        if !placement::submit_bound_in(
            &mut tx,
            &producer,
            placed.map(|(bytes, _)| bytes),
            producer_after,
            Some(&writes),
            Some(&contract),
            retry.map(|policy| placement::CompletionPin::PreviewRetry(Some(policy))),
        )? {
            return Err(Error::Invariant);
        }
        if let Some(dag) = &dag {
            for (task, after) in dag.followers() {
                submit_ordinary(&mut tx, &expected.follower(task), after)?;
            }
        }
        tx.execute(
            "INSERT INTO flow_native_v1.preview_materialization_v1 (incarnation, revision, task, assets, plan)
             VALUES ($1, $2, $3, $4, $5)",
            &[&deployment.incarnation, &id.revision, &id.task, &expected.assets(), &canonical],
        )?;
        let placed = match placed {
            None => None,
            Some((_, snapshot)) => {
                // Not an installed ordinary preview: no replacement route.
                let head = placement::lock_head_state(&mut tx, true)?;
                if head.revision.is_some() || head.installed_preview || head.owned_domains {
                    return Err(Error::Invariant);
                }
                let mut policy = snapshot.clone();
                policy.workers.clear();
                let mut incarnations = BTreeMap::new();
                for (index, (slot, facts)) in snapshot.workers.iter().enumerate() {
                    let incarnation = register_worker_in(
                        &mut tx,
                        &deployment,
                        slot,
                        snapshot.registration_runtimes.get(slot),
                        &flow_model::native_lifecycle::WorkerHost::detect_slot(
                            index,
                            snapshot.workers.len(),
                        ),
                    )?;
                    policy.workers.insert(incarnation.clone(), facts.clone());
                    incarnations.insert(slot.clone(), incarnation);
                }
                let bytes = policy.encode_for_activation()?;
                let revision =
                    placement::publish_locked(&mut tx, &deployment, None, &policy, &bytes, false)?;
                Some((revision, incarnations))
            }
        };
        tx.commit()?;
        Ok((
            Self {
                client: RefCell::new(client),
                deployment,
                object_storage: Default::default(),
                report: Default::default(),
            },
            placed,
        ))
    }

    /// Take the fresh, one-shot claim. Ordinary discovery and claim do not
    /// expose this graph, and an expired attempt does not become dispatchable.
    pub fn claim_preview_materialization(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>, Error> {
        self.claim_inner(
            id,
            worker_incarnation,
            lease_ms,
            protected::ClaimRoute::PreviewMaterialization,
        )
    }

    /// Called by the trusted local driver only after an actual CAS install of
    /// the standalone batch failed on the exact live fence. With remaining
    /// pinned budget, end the attempt as `retry_scheduled` with its immutable
    /// audit and leave the invocation waiting for the policy delay. `true`
    /// acknowledges history only (including an exact replay), never dispatch
    /// authority; `false` means no policy or budget and changes nothing.
    pub fn record_preview_materialization_staging_retry(
        &mut self,
        fence: &Fence,
    ) -> Result<bool, Error> {
        let id = &fence.invocation;
        validate(valid_fence(fence) && self.deployment.namespace == NAMESPACE && id.run == RUN)?;
        self.command(|tx| {
            if fence.deployment != self.deployment {
                return Err(Rejection::Stale.into());
            }
            let head = placement::lock_head_state(tx, false)?;
            let invocation = lock_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            let graph = read_graph(tx, &self.deployment, &head)?;
            if graph.dag.is_some() || graph.binding(id)?.1 != Role::Producer {
                return Err(Rejection::Conflict.into());
            }
            let Some(policy) = invocation.retry else {
                return Ok(false);
            };
            if !graph.plan.supports_staging_retry(policy) {
                return Err(Error::Invariant);
            }
            if let Some(audit) = ordinary_retry::scheduled(tx, &invocation)?
                && fence.epoch == 1
                && audit.attempt == fence.attempt
                && audit.worker == fence.worker_incarnation
                && audit.deployment == fence.deployment.incarnation
            {
                read_producer(tx, &self.deployment, &graph, true)?;
                return Ok(true);
            }
            if read_producer(tx, &self.deployment, &graph, true)?.status != "in_flight" {
                return Err(Rejection::Stale.into());
            }
            let (attempt, now) = active_fence(tx, Some(&invocation), fence)?;
            if attempt.preview_completion.is_some() {
                return Err(Rejection::Conflict.into());
            }
            if fence.epoch > i64::from(policy.max_retries) {
                return Ok(false);
            }
            let eligible = policy
                .eligible_for_retry(now, fence.epoch)
                .ok_or(Error::Invariant)?;
            if tx.execute(
                "UPDATE flow_native_v1.attempt
                 SET state = 'retry_scheduled', retry_recorded_ms = $2, retry_eligible_ms = $3
                 WHERE id = $1 AND state = 'active'",
                &[&attempt.id, &now, &eligible],
            )? != 1
            {
                return Err(Error::Invariant);
            }
            set_invocation_state(tx, id, "retry_waiting")?;
            Ok(true)
        })
    }

    /// Fence a completed-empty worker whose reply was lost. The exact live
    /// claim is required; this neither accepts an outcome nor releases scope.
    pub fn hold_preview_completed_empty(&mut self, fence: &Fence) -> Result<(), Error> {
        self.hold_preview_coverage(fence, Role::CompletedEmptyProducer)
    }

    /// Fence a mixed producer after a lost reply without accepting an outcome
    /// or releasing either reserved scope.
    pub fn hold_preview_mixed(&mut self, fence: &Fence) -> Result<(), Error> {
        self.hold_preview_coverage(fence, Role::MixedProducer)
    }

    fn hold_preview_coverage(&mut self, fence: &Fence, role: Role) -> Result<(), Error> {
        let id = &fence.invocation;
        validate(valid_fence(fence) && self.deployment.namespace == NAMESPACE && id.run == RUN)?;
        self.command(|tx| {
            if fence.deployment != self.deployment {
                return Err(Rejection::Stale.into());
            }
            let head = placement::lock_head_state(tx, false)?;
            let invocation = lock_invocation(tx, id)?;
            if verify_route(tx, &self.deployment, id, &head)? != role {
                return Err(Rejection::Conflict.into());
            }
            let (attempt, _) = active_fence(tx, invocation.as_ref(), fence)?;
            let [run, revision, task] = params(id);
            if tx.execute(
                "UPDATE flow_native_v1.attempt SET state = 'held' WHERE id = $1 AND state = 'active'",
                &[&attempt.id],
            )? != 1
                || tx.execute(
                    "UPDATE flow_native_v1.invocation SET state = 'held'
                     WHERE (run, revision, task, epoch) = ($1, $2, $3, $4) AND state = 'active'",
                    &[run, revision, task, &fence.epoch],
                )? != 1
            {
                return Err(Error::Invariant);
            }
            Ok(())
        })
    }

    /// Accept the exact mixed batch. Only fresh acceptance verifies durable
    /// local bytes, outside SQL. Replays verify retained evidence instead.
    pub fn complete_preview_mixed(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        validate(
            self.deployment.namespace == NAMESPACE
                && completion.fence.invocation.run == RUN
                && valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        let reference = mixed_reference(bundle).ok_or(Rejection::Invalid)?;
        if let Some(receipt) = self.preflight_preview_mixed(completion, bundle)? {
            return Ok(receipt);
        }
        cas.verify_durable(reference, byte_limit, deadline)
            .map_err(Error::Artifact)?;
        self.complete_verified_preview_mixed(completion, bundle)
    }

    /// Accept all exact local outputs under one live native fence. Verify the
    /// entire batch in the trusted immutable CAS before opening the acceptance
    /// transaction; replay only checks retained evidence.
    pub fn complete_local_materializations(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        validate(
            self.deployment.namespace == NAMESPACE
                && completion.fence.invocation.run == RUN
                && valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        let outputs = preview_outputs(bundle).ok_or(Rejection::Invalid)?;
        self.inspect(|tx| {
            let head = placement::read_head_state(tx)?;
            let graph = read_graph(tx, &self.deployment, &head)?;
            if graph.binding(&completion.fence.invocation)?.1 != Role::Producer {
                return Err(Rejection::Conflict.into());
            }
            graph.validate_standalone_authority(tx, &self.deployment)?;
            if graph.plan.selection().is_some() && !graph.plan.contract().matches(bundle) {
                return Err(Rejection::Conflict.into());
            }
            Ok(())
        })?;
        if self.lookup(&completion.commit)?.is_some() {
            return self.replay_local_bundle(completion, bundle);
        }
        let mut remaining = byte_limit;
        for output in outputs {
            let Coverage::Materialized(reference) = &output.coverage else {
                return Err(Error::Invariant);
            };
            cas.verify_durable(reference, remaining, deadline)
                .map_err(Error::Artifact)?;
            remaining = remaining
                .checked_sub(reference.byte_count())
                .ok_or(Error::Invariant)?;
        }
        self.complete_verified_local_materialization(completion, bundle)
    }

    /// Passively inspect one exact asset using one read-only database snapshot.
    /// A past deadline is displayed as held without updating the attempt.
    /// A gated producer stays pending if a prerequisite fails or is lost;
    /// any retained producer attempt must have successful receipts for all prerequisites.
    pub fn inspect_preview_materialization(
        client: &mut Client,
        asset: &str,
    ) -> Result<PreviewMaterializationReport, Error> {
        inspect_snapshot(client, asset, |tx, deployment, graph, active| {
            inspect(tx, deployment, graph, asset, active)
        })
    }

    /// Read the exact accepted local artifact (task, commit, reference) for one
    /// artifact output of a standalone whole, subset or mixed producer, or the dependent scalar chain.
    /// Uses the same read-only snapshot and retained proof as inspection, without opening the
    /// CAS or granting execution or publication authority.
    pub fn preview_materialization_restore_target(
        client: &mut Client,
        asset: &str,
    ) -> Result<(String, String, ArtifactRef), Error> {
        inspect_snapshot(client, asset, |tx, deployment, graph, active| {
            let plan = &graph.plan;
            if !plan.has_restore_artifact_slot(asset)
                || graph
                    .dag
                    .as_ref()
                    .is_some_and(|dag| dag.dependent_chain().is_none() || plan.assets().len() != 1)
            {
                return Err(Rejection::Conflict.into());
            }
            let accepted = read_producer(tx, deployment, graph, active)?;
            let record = match (accepted.materialized, accepted.mixed_outputs) {
                (Some(mut materialized), None) => materialized.records.remove(asset),
                (None, Some(mixed)) => mixed.into_materialization(asset),
                _ => return Err(Rejection::Conflict.into()),
            }
            .ok_or(Error::Invariant)?;
            let count = plan.assets().len() as i64;
            if !tx
                .query_one(
                    include_str!("preview_materialization_restore.sql"),
                    &[&count],
                )?
                .try_get::<_, bool>(0)?
            {
                return Err(Error::Invariant);
            }
            Ok((
                plan.invocation.id.task.clone(),
                record.commit,
                record.artifact,
            ))
        })
    }
}

fn inspect_snapshot<T>(
    client: &mut Client,
    asset: &str,
    read: impl FnOnce(&mut Transaction<'_>, &Deployment, &Graph, bool) -> Result<T, Error>,
) -> Result<T, Error> {
    validate(valid_preview_asset_key(asset))?;
    let mut tx = read_transaction(client)?;
    local_preview::require_preview_server(&mut tx)?;
    if !has_marker(&mut tx)? {
        return Err(Error::UnsupportedFormat);
    }
    check_format(&mut tx)?;
    let row = tx
        .query_opt(
            concat!(
                "SELECT d.incarnation, d.active AND d.physical_binding = ",
                physical_binding!(),
                " FROM flow_native_v1.deployment d
                 JOIN flow_native_v1.preview_materialization_v1 m USING (singleton, incarnation)
                 WHERE d.singleton AND d.namespace = $1"
            ),
            &[&NAMESPACE],
        )?
        .ok_or(Rejection::Conflict)?;
    let deployment = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: row.try_get(0)?,
    };
    let active = row.try_get(1)?;
    let head = placement::read_head_state(&mut tx)?;
    let graph = read_graph(&mut tx, &deployment, &head)?;
    let result = read(&mut tx, &deployment, &graph, active)?;
    tx.commit()?;
    Ok(result)
}

/// Reuse the retained materialization proof in a catalog transaction whose
/// deployment identity and active state have already been checked.
#[cfg(target_os = "linux")]
pub(super) fn catalog_materialization_reports(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    assets: &[String],
) -> Result<Vec<PreviewMaterializationReport>, Error> {
    local_preview::require_preview_server(tx)?;
    if deployment.namespace != NAMESPACE || !has_marker(tx)? {
        return Err(Error::UnsupportedFormat);
    }
    let marked = tx.query_opt(
        "SELECT 1 FROM flow_native_v1.preview_materialization_v1 WHERE singleton AND incarnation = $1",
        &[&deployment.incarnation],
    )?;
    if marked.is_none() {
        return Err(Rejection::Conflict.into());
    }
    let head = placement::read_head_state(tx)?;
    let graph = read_graph(tx, deployment, &head)?;
    assets
        .iter()
        .map(|asset| inspect(tx, deployment, &graph, asset, true))
        .collect()
}

/// Per-asset reports of this deployment's retained materialization DAG, in
/// the workspace catalog's read-only snapshot (whose active deployment is
/// already pinned). `None` when the database keeps no DAG route for it,
/// including a route whose graph this passive read does not serve.
pub(super) fn catalog_dag_reports(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<Option<Vec<PreviewMaterializationReport>>, Error> {
    if deployment.namespace != NAMESPACE || !has_marker(tx)? {
        return Ok(None);
    }
    let marked = tx.query_opt(
        "SELECT 1 FROM flow_native_v1.preview_materialization_v1 WHERE singleton AND incarnation = $1",
        &[&deployment.incarnation],
    )?;
    if marked.is_none() {
        return Ok(None);
    }
    local_preview::require_preview_server(tx)?;
    let head = placement::read_head_state(tx)?;
    let graph = match read_graph(tx, deployment, &head) {
        Ok(graph) => graph,
        Err(Error::Rejected(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    if graph.dag.is_none() {
        return Ok(None);
    }
    graph
        .plan
        .assets()
        .iter()
        .map(|asset| inspect(tx, deployment, &graph, asset, true))
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

fn canonical_selection(selection: &PreviewMaterializationSelection) -> Result<String, Error> {
    serde_json::to_string(selection).map_err(|_| Error::Invariant)
}

// A canonical JSON string is disjoint from the retained subset and DAG formats.
fn canonical_completed_empty(asset: &str) -> Result<String, Error> {
    serde_json::to_string(asset).map_err(|_| Error::Invariant)
}

// Same retained plan shape as SQLite; distinct from the DAG and subset objects.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedPin<A, E> {
    declared_assets: A,
    empty_asset: E,
}

fn canonical_mixed(assets: &[String], empty_asset: &str) -> Result<String, Error> {
    serde_json::to_string(&MixedPin {
        declared_assets: assets,
        empty_asset,
    })
    .map_err(|_| Error::Invariant)
}

pub(super) fn mixed_reference(bundle: &ResultBundle) -> Option<&ArtifactRef> {
    if bundle.workspace() != NAMESPACE {
        return None;
    }
    bundle
        .mixed_outputs()?
        .iter()
        .find_map(|output| match &output.coverage {
            Coverage::Materialized(reference)
                if reference.workspace_id() == NAMESPACE
                    && reference.s3_object().is_none()
                    && reference.byte_count() <= MAX_ARTIFACT_BYTES =>
            {
                Some(reference)
            }
            _ => None,
        })
}

fn output_pin(plan: &PreviewMaterialization) -> Result<(WriteSet, String), Error> {
    let (writes, contract) = if let Some(mixed) = plan.mixed_contract() {
        (mixed.writes(NAMESPACE), mixed.canonical_json())
    } else if let Some(empty) = plan.completed_empty_contract() {
        (empty.writes(NAMESPACE), empty.canonical_json())
    } else {
        let materialized = plan.contract();
        (
            materialized.writes(NAMESPACE),
            materialized.canonical_json(),
        )
    };
    Ok((writes.map_err(|_| Error::Invariant)?, contract))
}

fn reconstruct_subset(
    id: &InvocationId,
    selection: &PreviewMaterializationSelection,
) -> Option<PreviewMaterialization> {
    let expected = PreviewMaterialization::new_subset_batch(
        &id.task,
        &id.revision,
        &selection.declared_assets,
        &selection.requested_assets,
    )
    .ok()?;
    (expected.selection() == Some(selection)).then_some(expected)
}

fn submit_ordinary(
    tx: &mut Transaction<'_>,
    invocation: &Invocation,
    after: &[String],
) -> Result<(), Error> {
    if !placement::submit_bound_in(tx, invocation, None, after, None, None, None)? {
        return Err(Error::Invariant);
    }
    Ok(())
}

pub(super) fn has_marker(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT to_regclass('flow_native_v1.preview_materialization_v1') IS NOT NULL",
            &[],
        )?
        .try_get(0)?)
}

/// Detect the reserved route even in a partial dump missing the marker.
pub(super) fn has_route(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(has_marker(tx)?
        || tx
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE run = $1)",
                &[&RUN],
            )?
            .try_get(0)?)
}

struct Graph {
    plan: PreviewMaterialization,
    /// The sole policy revision of a placed standalone all-required producer.
    placement_revision: Option<i64>,
    producer: LockedInvocation,
    ordinary: Vec<(LockedInvocation, Role)>,
    dag: Option<InstalledMaterializationGraphPlan>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    Producer,
    CompletedEmptyProducer,
    MixedProducer,
    Scalar,
    ArtifactPrerequisite,
}

impl Role {
    pub(super) fn is_producer(self) -> bool {
        matches!(
            self,
            Self::Producer | Self::CompletedEmptyProducer | Self::MixedProducer
        )
    }

    fn accepts_ordinary(self, bundle: &ResultBundle) -> bool {
        bundle.is_inline_ordinary()
            || (self == Self::ArtifactPrerequisite && preview_artifact(bundle).is_some())
    }
}

impl Graph {
    fn binding(&self, id: &InvocationId) -> Result<(&LockedInvocation, Role), Error> {
        if self.producer.invocation.id == *id {
            let role = if self.plan.is_completed_empty() {
                Role::CompletedEmptyProducer
            } else if self.plan.mixed_contract().is_some() {
                Role::MixedProducer
            } else {
                Role::Producer
            };
            return Ok((&self.producer, role));
        }
        self.ordinary
            .iter()
            .find(|(node, _)| node.invocation.id == *id)
            .map(|(node, role)| (node, *role))
            .ok_or_else(|| Rejection::Conflict.into())
    }

    fn validate_standalone_authority(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
    ) -> Result<(), Error> {
        if self.plan.selection().is_some()
            || self.plan.is_completed_empty()
            || self.plan.mixed_contract().is_some()
        {
            read_producer(tx, deployment, self, true)?;
        }
        Ok(())
    }
}

pub(super) fn verify_route(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
    head: &placement::Head,
) -> Result<Role, Error> {
    let graph = read_graph(tx, deployment, head)?;
    let role = graph.binding(id)?.1;
    graph.validate_standalone_authority(tx, deployment)?;
    Ok(role)
}

pub(super) fn verify_mixed_request(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
    head: &placement::Head,
    bundle: &ResultBundle,
) -> Result<(), Error> {
    let graph = read_graph(tx, deployment, head)?;
    if graph.binding(id)?.1 != Role::MixedProducer
        || mixed_reference(bundle).is_none()
        || !graph
            .plan
            .mixed_contract()
            .is_some_and(|contract| contract.matches(bundle))
    {
        return Err(Rejection::Conflict.into());
    }
    graph.validate_standalone_authority(tx, deployment)
}

/// Under the invocation lock, capture the committed predecessor evidence and
/// validate any required scalar receipts before a claim or reservation.
pub(super) fn claim_predecessors(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    head: &placement::Head,
) -> Result<Option<Vec<PredecessorEvidence>>, Error> {
    let id = &invocation.invocation.id;
    // Read acceptance first: under READ COMMITTED, reading the root invocation
    // first could see it in flight and then observe its newly committed receipt.
    let evidence = predecessors::successful(tx, id, &invocation.predecessors)?;
    let graph = read_graph(tx, deployment, head)?;
    let (bound, _) = graph.binding(id)?;
    if bound.predecessors != invocation.predecessors {
        return Err(Error::Invariant);
    }
    graph.validate_standalone_authority(tx, deployment)?;
    let Some(evidence) = evidence else {
        return Ok(None);
    };
    let gates = graph
        .dag
        .as_ref()
        .map_or(0, |dag| dag.scalar_gate(&graph.plan.invocation.id, id));
    if gates != 0 {
        let nodes = graph.ordinary.get(..gates).ok_or(Error::Invariant)?;
        // Direct evidence is the suffix of the required topological prefix:
        // both roots for a two-input producer, or only B for A → B → M.
        let indirect = gates.checked_sub(evidence.len()).ok_or(Error::Invariant)?;
        for (index, (node, role)) in nodes.iter().enumerate() {
            let (_, completion) = ordinary_state(tx, deployment, node, *role)?;
            let completion = completion.ok_or(Error::Invariant)?;
            if *role != Role::Scalar || completion.status != OutcomeStatus::Succeeded {
                return Err(Error::Invariant);
            }
            if let Some(direct) = index.checked_sub(indirect).and_then(|i| evidence.get(i))
                && (node.invocation.id.task != direct.task
                    || completion.commit != direct.commit
                    || completion.outcome != direct.outcome)
            {
                return Err(Error::Invariant);
            }
        }
    }
    Ok(Some(evidence))
}

/// Verify retained result metadata without requiring the CAS to exist.
pub(super) fn verify_bundle(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    id: &InvocationId,
    head: &placement::Head,
    commit: &str,
    bundle: &ResultBundle,
) -> Result<(), Error> {
    let graph = read_graph(tx, deployment, head)?;
    let (invocation, role) = graph.binding(id)?;
    graph.validate_standalone_authority(tx, deployment)?;
    let valid = match role {
        Role::Producer => graph.plan.contract().matches(bundle),
        Role::CompletedEmptyProducer => graph
            .plan
            .completed_empty_contract()
            .is_some_and(|contract| contract.matches(bundle)),
        Role::MixedProducer => {
            mixed_reference(bundle).is_some()
                && graph
                    .plan
                    .mixed_contract()
                    .is_some_and(|contract| contract.matches(bundle))
        }
        Role::Scalar | Role::ArtifactPrerequisite => role.accepts_ordinary(bundle),
    };
    if !valid {
        return Err(Error::Invariant);
    }
    if role == Role::ArtifactPrerequisite {
        let attempt = read_attempt(tx, deployment, id, None)?.ok_or(Error::Invariant)?;
        if invocation.epoch != 1
            || invocation.state != "complete"
            || attempt.try_get::<_, &str>(2)? != "complete"
            || attempt.try_get::<_, Option<bool>>(4)?.is_some()
            || attempt.try_get::<_, Option<&str>>(5)? != Some(commit)
        {
            return Err(Error::Invariant);
        }
        let (completed, bytes) = accepted(tx, deployment, id, &attempt, commit)?;
        if completed.status != OutcomeStatus::Succeeded
            || bytes.as_deref() != Some(bundle.canonical_bytes())
        {
            return Err(Error::Invariant);
        }
    }
    Ok(())
}

fn read_graph(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    head: &placement::Head,
) -> Result<Graph, Error> {
    if deployment.namespace != NAMESPACE
        || !valid_deployment(deployment)
        || head.installed_preview
        || head.owned_domains
        || !has_marker(tx)?
        || local_preview::has_marker(tx)?
    {
        return Err(Rejection::Conflict.into());
    }
    let row = tx
        .query_opt(
            "SELECT run, revision, task, assets, plan FROM flow_native_v1.preview_materialization_v1
             WHERE singleton AND incarnation = $1",
            &[&deployment.incarnation],
        )?
        .ok_or(Error::Invariant)?;
    let id = invocation_id(&row);
    let assets: Vec<String> = row.try_get(3)?;
    let retained: Option<&str> = row.try_get(4)?;
    let (plan, dag) = read_plan(&id, &assets, retained)?;
    if id != plan.invocation.id || assets != plan.assets() {
        return Err(Error::Invariant);
    }
    let producer_after = dag
        .as_ref()
        .map_or(&[][..], InstalledMaterializationGraphPlan::producer_after);
    let followers = dag
        .as_ref()
        .map_or(&[][..], InstalledMaterializationGraphPlan::followers);
    let (producer_invocation, prerequisites, prerequisite_role) = match &dag {
        Some(dag) => (
            dag.producer_invocation(&plan)
                .map_err(|_| Error::Invariant)?,
            dag.prerequisite_bindings(&plan)
                .map_err(|_| Error::Invariant)?,
            if dag.has_artifact_input() {
                Role::ArtifactPrerequisite
            } else {
                Role::Scalar
            },
        ),
        None => (plan.invocation.clone(), Vec::new(), Role::Scalar),
    };
    let count: i64 = tx
        .query_one(
            "SELECT count(*) FROM (SELECT 1 FROM flow_native_v1.invocation LIMIT 5) graph",
            &[],
        )?
        .try_get(0)?;
    if count != 1 + prerequisites.len() as i64 + followers.len() as i64 {
        return Err(Error::Invariant);
    }
    let (writes, contract) = output_pin(&plan)?;
    // Only a standalone all-required producer can carry a placement binding,
    // under the single policy activated by its initialization.
    let placeable = dag.is_none()
        && plan.selection().is_none()
        && !plan.is_completed_empty()
        && plan.mixed_empty_asset().is_none();
    let producer = check_binding(
        tx,
        &producer_invocation,
        producer_after,
        Some(&writes),
        Some(&contract),
        placeable,
    )?;
    if producer
        .retry
        .is_some_and(|policy| !plan.supports_staging_retry(policy))
    {
        return Err(Error::Invariant);
    }
    let placement_revision = match (producer.placement.is_some(), head.revision) {
        (false, None) => None,
        (true, Some(1)) => Some(1),
        (false, Some(_)) => return Err(Rejection::Conflict.into()),
        (true, _) => return Err(Error::Invariant),
    };
    let ordinary = prerequisites
        .into_iter()
        .map(|(invocation, after)| (invocation, after, prerequisite_role))
        .chain(
            followers
                .iter()
                .map(|(task, after)| (plan.follower(task), after.as_slice(), Role::Scalar)),
        )
        .map(|(invocation, after, role)| {
            check_binding(tx, &invocation, after, None, None, false).map(|node| (node, role))
        })
        .collect::<Result<_, _>>()?;
    Ok(Graph {
        plan,
        placement_revision,
        producer,
        ordinary,
        dag,
    })
}

fn read_plan(
    id: &InvocationId,
    assets: &[String],
    retained: Option<&str>,
) -> Result<
    (
        PreviewMaterialization,
        Option<InstalledMaterializationGraphPlan>,
    ),
    Error,
> {
    if let Some(raw) = retained
        && let Ok(pin) = serde_json::from_str::<MixedPin<Vec<String>, String>>(raw)
    {
        let plan = PreviewMaterialization::new_mixed(
            &id.task,
            &id.revision,
            &pin.declared_assets,
            &pin.empty_asset,
        )
        .map_err(|_| Error::Invariant)?;
        if raw != canonical_mixed(plan.assets(), &pin.empty_asset)? {
            return Err(Error::Invariant);
        }
        return Ok((plan, None));
    }
    if let Some(raw) = retained
        && let Ok(asset) = serde_json::from_str::<String>(raw)
    {
        if raw != canonical_completed_empty(&asset)? {
            return Err(Error::Invariant);
        }
        let plan = PreviewMaterialization::new_completed_empty(&id.task, &id.revision, &asset)
            .map_err(|_| Error::Invariant)?;
        return Ok((plan, None));
    }
    // The strict selection object is disjoint from the existing DAG encodings.
    // The assets column still holds required outputs, not declarations. The
    // producer inputs digest binds the full canonical selection independently.
    if let Some(raw) = retained
        && let Ok(selection) = serde_json::from_str::<PreviewMaterializationSelection>(raw)
    {
        let plan = reconstruct_subset(id, &selection).ok_or(Error::Invariant)?;
        if raw != canonical_selection(&selection)? {
            return Err(Error::Invariant);
        }
        return Ok((plan, None));
    }
    let plan = PreviewMaterialization::new_batch(&id.task, &id.revision, assets)
        .map_err(|_| Error::Invariant)?;
    let dag = retained
        .map(|raw| InstalledMaterializationGraphPlan::parse(&plan, raw))
        .transpose()
        .map_err(|_| Error::Invariant)?;
    Ok((plan, dag))
}

fn check_binding(
    tx: &mut impl TransactionSql,
    expected: &Invocation,
    after: &[String],
    writes: Option<&WriteSet>,
    outputs: Option<&str>,
    placeable: bool,
) -> Result<LockedInvocation, Error> {
    let id = &expected.id;
    let invocation = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
    let scope_count = writes.map_or(0, |w| w.scopes().len() as i32);
    if &invocation.invocation != expected
        || (invocation.placement.is_some() && !placeable)
        || invocation.predecessors != after
        || (invocation.retry.is_some() && !placeable)
        || invocation.protected
        || invocation.gated_dispatch
        || invocation.once_only
        || !tx.query_one(
            "SELECT scope_count = $4 AND required_outputs IS NOT DISTINCT FROM $5::text
                    AND capture_contract IS NULL AND consumption_contract IS NULL AND protected_consumption IS NULL
             FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1, $2, $3)",
            &[&id.run, &id.revision, &id.task, &scope_count, &outputs],
        )?.try_get::<_, bool>(0)?
        || !write_scope::matches_declaration(tx, id, writes)?
    {
        return Err(Error::Invariant);
    }
    Ok(invocation)
}

/// The sole original reservation a retried standalone batch keeps across its
/// attempts, for a claim or completion of `epoch` > 1.
pub(super) fn retained_generation(
    tx: &mut impl TransactionSql,
    invocation: &LockedInvocation,
    epoch: i64,
) -> Result<Option<i64>, Error> {
    let id = &invocation.invocation.id;
    if id.run != RUN || epoch < 2 || invocation.retry.is_none() {
        return Ok(None);
    }
    ordinary_retry::scheduled(tx, invocation)?.ok_or(Error::Invariant)?;
    Ok(Some(
        tx.query_opt(
            "SELECT generation FROM flow_native_v1.write_reservation
             WHERE (run, revision, task, epoch) = ($1, $2, $3, 1) AND NOT released",
            &params(id),
        )?
        .ok_or(Error::Invariant)?
        .try_get(0)?,
    ))
}

fn read_attempt(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
    placement_revision: Option<i64>,
) -> Result<Option<Row>, Error> {
    read_attempt_at(tx, deployment, id, 1, placement_revision)
}

/// The attempt of one epoch with the invocation's sole reservation, which a
/// retried standalone batch retains from its first attempt.
fn read_attempt_at(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
    epoch: i64,
    placement_revision: Option<i64>,
) -> Result<Option<Row>, Error> {
    let row = tx.query_opt(
        "SELECT t.id, t.worker, t.state, t.deadline_ms, r.released, a.commit_id
         FROM flow_native_v1.attempt t JOIN flow_native_v1.worker w ON w.incarnation = t.worker
         LEFT JOIN flow_native_v1.write_reservation r
            ON (t.run, t.revision, t.task) = (r.run, r.revision, r.task)
         LEFT JOIN (flow_native_v1.acceptance a JOIN flow_native_v1.outcome_outbox o USING (commit_id))
            ON a.attempt = t.id AND NOT a.captured AND NOT a.reconciled AND a.consumption IS NULL
         WHERE (t.run, t.revision, t.task, t.epoch) = ($1, $2, $3, $6)
           AND w.deployment = $4 AND t.placement_revision IS NOT DISTINCT FROM $5::bigint
           AND t.dispatch_gate IS NULL",
        &[&id.run, &id.revision, &id.task, &deployment.incarnation, &placement_revision, &epoch],
    )?;
    if let Some(row) = &row
        && (!valid_key(row.try_get(0)?)
            || !valid_key(row.try_get(1)?)
            || row.try_get::<_, i64>(3)? <= 0)
    {
        return Err(Error::Invariant);
    }
    Ok(row)
}

fn accepted(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
    attempt: &Row,
    commit: &str,
) -> Result<(Completion, Option<Vec<u8>>), Error> {
    accepted_at(tx, deployment, id, 1, attempt, commit)
}

fn accepted_at(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
    epoch: i64,
    attempt: &Row,
    commit: &str,
) -> Result<(Completion, Option<Vec<u8>>), Error> {
    let row = tx.query_one(LOOKUP, &[&commit])?;
    let bytes = row.try_get(11)?;
    let completed = preview_completion::checked_receipt(row, NAMESPACE)?.completion;
    let fence = &completed.fence;
    if !valid_key(commit)
        || !valid_digest(&completed.outcome)
        || fence.deployment != *deployment
        || fence.invocation != *id
        || fence.epoch != epoch
        || fence.attempt != attempt.try_get::<_, &str>(0)?
        || fence.worker_incarnation != attempt.try_get::<_, &str>(1)?
    {
        return Err(Error::Invariant);
    }
    Ok((completed, bytes))
}

#[cfg(all(unix, feature = "unix-control"))]
pub(super) fn verify_local_bytes(
    bundle: &ResultBundle,
    artifacts: Option<&LocalArtifacts>,
    deadline: Instant,
) -> Result<(), Error> {
    let mut remaining = MAX_ARTIFACT_BYTES;
    let mut verify = |reference: &ArtifactRef| {
        artifacts
            .ok_or(Rejection::Invalid)?
            .verify_durable(reference, remaining, deadline)
            .map_err(Error::Artifact)?;
        remaining = remaining
            .checked_sub(reference.byte_count())
            .ok_or(Error::Invariant)?;
        Ok::<_, Error>(())
    };
    if let Some(outputs) = preview_outputs(bundle) {
        for output in outputs {
            let Coverage::Materialized(reference) = &output.coverage else {
                return Err(Error::Invariant);
            };
            verify(reference)?;
        }
    } else if let Some(reference) = mixed_reference(bundle).or_else(|| bundle::local_return(bundle))
    {
        verify(reference)?;
    }
    Ok(())
}

fn ordinary_state(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    node: &LockedInvocation,
    role: Role,
) -> Result<(bool, Option<Completion>), Error> {
    let id = &node.invocation.id;
    let row = read_attempt(tx, deployment, id, None)?;
    match (node.epoch, node.state.as_str(), row) {
        (0, "ready" | "cancelled", None) => Ok((false, None)),
        (1, state, Some(row)) => {
            if row.try_get::<_, Option<bool>>(4)?.is_some()
                || predecessors::successful(tx, id, &node.predecessors)?.is_none()
            {
                return Err(Error::Invariant);
            }
            match (
                state,
                row.try_get::<_, &str>(2)?,
                row.try_get::<_, Option<&str>>(5)?,
            ) {
                ("active", "active", None) | ("held" | "cancel_held", "held", None) => {
                    Ok((true, None))
                }
                ("complete", "complete", Some(commit)) => {
                    let (completed, bytes) = accepted(tx, deployment, id, &row, commit)?;
                    match (completed.status, bytes) {
                        (OutcomeStatus::Failed, None) => (),
                        (OutcomeStatus::Succeeded, Some(bytes))
                            if role.accepts_ordinary(&bundle::decode_bytes(
                                &bytes,
                                &completed.outcome,
                                NAMESPACE,
                            )?) => {}
                        _ => return Err(Error::Invariant),
                    }
                    Ok((true, Some(completed)))
                }
                _ => Err(Error::Invariant),
            }
        }
        _ => Err(Error::Invariant),
    }
}

fn inspect(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    graph: &Graph,
    asset: &str,
    active: bool,
) -> Result<PreviewMaterializationReport, Error> {
    let plan = &graph.plan;
    // A negative projection must not hide corrupt pins or accepted evidence.
    let ProducerState {
        mut status,
        materialized,
        completed_empty,
        mixed_outputs,
    } = read_producer(tx, deployment, graph, active)?;
    let selection = plan.selection();
    let declared = selection.map_or(plan.assets(), |s| s.declared_assets.as_slice());
    if !declared.iter().any(|key| key == asset) {
        return Err(Rejection::Conflict.into());
    }
    let (mut materialization, mut materializations, mut supplied_inputs) = (None, None, None);
    if !plan.assets().iter().any(|key| key == asset) {
        status = "unrequested";
    } else if let Some(MaterializedProducer {
        records,
        supplied_inputs: inputs,
    }) = materialized
    {
        let mut evidence = report_materializations(records);
        supplied_inputs = inputs;
        if plan.assets().len() == 1 {
            materialization = Some(evidence.remove(asset).ok_or(Error::Invariant)?);
        } else {
            materializations = Some(evidence);
        }
    }
    Ok(PreviewMaterializationReport {
        version: 1,
        task: plan.invocation.id.task.clone(),
        asset: asset.into(),
        status,
        materialization,
        materializations,
        selection: selection.cloned(),
        mixed_outputs: mixed_outputs.map(PreviewMixedOutputRecords::into_evidence),
        supplied_inputs,
        completed_empty,
    })
}

struct ProducerState {
    status: &'static str,
    materialized: Option<MaterializedProducer>,
    completed_empty: Option<PreviewCompletedEmptyEvidence>,
    mixed_outputs: Option<PreviewMixedOutputRecords>,
}

struct MaterializedProducer {
    records: BTreeMap<String, NativeMaterialization>,
    supplied_inputs: Option<Vec<PreviewSuppliedInput>>,
}

fn read_producer(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    graph: &Graph,
    active: bool,
) -> Result<ProducerState, Error> {
    let invocation = &graph.producer;
    let id = &invocation.invocation.id;
    let plan = &graph.plan;
    let chain = graph.dag.as_ref().and_then(|dag| dag.dependent_chain());
    let mut scalar_receipts = Vec::new();
    let mut attempts = invocation.epoch;
    let mut acceptances = i64::from(invocation.state == "complete");
    for (node, role) in &graph.ordinary {
        let (has_attempt, completion) = ordinary_state(tx, deployment, node, *role)?;
        attempts += i64::from(has_attempt);
        acceptances += i64::from(completion.is_some());
        if chain.is_some()
            && let Some(completion) = completion
            && completion.status == OutcomeStatus::Succeeded
        {
            scalar_receipts.push(completion);
        }
    }
    if invocation.epoch >= 1
        && (predecessors::successful(tx, id, &invocation.predecessors)?.is_none()
            || (chain.is_some() && scalar_receipts.len() != 2))
    {
        return Err(Error::Invariant);
    }
    if !tx
        .query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.attempt) = $1
            AND (SELECT count(*) FROM flow_native_v1.write_reservation) = $2
            AND (SELECT count(*) FROM flow_native_v1.acceptance) = $3
            AND (SELECT count(*) FROM flow_native_v1.outcome_outbox) = $3
            AND (SELECT count(*) FROM flow_native_v1.deployment_incarnation) = 1",
            &[&attempts, &invocation.epoch.min(1), &acceptances],
        )?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    // A claim reserves the whole declaration once, but locks one anchor per
    // selected whole-asset scope. The checked declaration and unique anchor
    // keys make exact cardinality plus membership an exact set comparison.
    let anchors = invocation.epoch * plan.assets().len() as i64;
    if (plan.selection().is_some() || plan.is_completed_empty() || plan.mixed_contract().is_some())
        && !tx
            .query_one(
                "SELECT (SELECT count(*) FROM flow_native_v1.write_anchor) = $1
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_anchor k
                     WHERE NOT EXISTS (SELECT 1 FROM flow_native_v1.declared_write d
                         WHERE (d.kind, d.name) = (k.kind, k.name)))
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_exclusion_release)
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.held_resolution)
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.source_capture)",
                &[&anchors],
            )?
            .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    // A retried standalone batch: the first attempt is the immutable scheduled
    // audit of the classified staging failure, under the same placement.
    let scheduled = ordinary_retry::scheduled(tx, invocation)?;
    let retried = match (invocation.retry, invocation.epoch, scheduled.is_some()) {
        (None, 0 | 1, false) | (Some(_), 0 | 1, false) => false,
        (Some(_), 1, true) => {
            if !matches!(invocation.state.as_str(), "retry_waiting" | "cancel_held") {
                return Err(Error::Invariant);
            }
            true
        }
        (Some(_), 2, true) => true,
        _ => return Err(Error::Invariant),
    };
    if retried {
        {
            let audit = scheduled.as_ref().ok_or(Error::Invariant)?;
            let first = read_attempt(tx, deployment, id, graph.placement_revision)?
                .ok_or(Error::Invariant)?;
            if audit.deployment != deployment.incarnation
                || first.try_get::<_, &str>(0)? != audit.attempt
                || first.try_get::<_, &str>(2)? != "retry_scheduled"
                // The shared reservation is checked with the current attempt.
                || first.try_get::<_, Option<bool>>(4)?.is_none()
                || first.try_get::<_, Option<&str>>(5)?.is_some()
            {
                return Err(Error::Invariant);
            }
        }
    }
    let row = read_attempt_at(
        tx,
        deployment,
        id,
        invocation.epoch,
        graph.placement_revision,
    )?;
    let mut materialized = None;
    let mut completed_empty = None;
    let mut mixed_outputs = None;
    let status = match (invocation.epoch, invocation.state.as_str(), row) {
        (0, "ready", None) => "pending",
        (epoch @ 1..=2, state, Some(row)) => match (
            state,
            row.try_get::<_, &str>(2)?,
            row.try_get::<_, Option<bool>>(4)?,
            row.try_get::<_, Option<&str>>(5)?,
        ) {
            ("active", "active", Some(false), None) => {
                if active && row.try_get::<_, i64>(3)? > clock_ms(tx)? {
                    "in_flight"
                } else {
                    "held"
                }
            }
            ("held" | "cancel_held", "held", Some(false), None) => "held",
            ("retry_waiting", "retry_scheduled", Some(false), None) if epoch == 1 => {
                "retry_waiting"
            }
            ("cancel_held", "retry_scheduled", Some(false), None) if epoch == 1 => "held",
            ("complete", "complete", Some(released), Some(commit)) => {
                let (completed, bytes) = accepted_at(tx, deployment, id, epoch, &row, commit)?;
                match (completed.status, bytes, released) {
                    (OutcomeStatus::Failed, None, false)
                        if completed.outcome == failed_outcome() =>
                    {
                        "failed"
                    }
                    (OutcomeStatus::Succeeded, Some(bytes), true) => {
                        let bundle = bundle::decode_bytes(&bytes, &completed.outcome, NAMESPACE)?;
                        if plan.is_completed_empty() {
                            let expected = plan
                                .completed_empty_bundle()
                                .map_err(|_| Error::Invariant)?;
                            if bundle.canonical_bytes() != expected.canonical_bytes() {
                                return Err(Error::Invariant);
                            }
                            completed_empty = Some(PreviewCompletedEmptyEvidence {
                                commit: commit.into(),
                            });
                            "succeeded"
                        } else if plan.mixed_contract().is_some() {
                            mixed_outputs = Some(
                                plan.mixed_records(commit, &bundle)
                                    .map_err(|_| Error::Invariant)?,
                            );
                            "succeeded"
                        } else {
                            let records = plan
                                .materialized_records(commit, &bundle)
                                .map_err(|_| Error::Invariant)?;
                            let supplied_inputs = if let Some(chain) = chain {
                                let [first, second] = scalar_receipts.as_slice() else {
                                    return Err(Error::Invariant);
                                };
                                Some(
                                    chain
                                        .supplied_inputs(first, second, &completed)
                                        .map_err(|_| Error::Invariant)?,
                                )
                            } else {
                                None
                            };
                            materialized = Some(MaterializedProducer {
                                records,
                                supplied_inputs,
                            });
                            "succeeded"
                        }
                    }
                    _ => return Err(Error::Invariant),
                }
            }
            _ => return Err(Error::Invariant),
        },
        _ => return Err(Error::Invariant),
    };
    Ok(ProducerState {
        status,
        materialized,
        completed_empty,
        mixed_outputs,
    })
}
