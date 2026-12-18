//! Ordinary `flow run` asset tasks in one fresh, unconfigured PostgreSQL
//! local graph.
//!
//! Each asset task pins its own [`AssetOutputContract`] (required or subset
//! outputs and named checks) in `required_outputs`, with declared writes for
//! every declared slot. Every other task keeps the plan-wide contract: local
//! bytes or scalars, or the local-CAS managed object descriptor map. Object
//! and scalar returns never carry asset coverage; only an asset task's
//! accepted bundle does, after its local blobs were verified durable.

use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    result_bundle::{AssetOutputContract, Coverage, ProposedOutcome, ResultBundle},
};
use flow_store::native_task::local_preview::{NAMESPACE, RUN, matches_scalar_failure};

/// The tagged prefix of a retained asset pin (see [`AssetOutputContract::is_pin`]).
pub(super) const PIN_PREFIX: &str = r#"{"format":"asset-output-contract-v1","#;

/// Total bytes of the local blobs one asset completion may reference. The
/// trusted runner verifies each blob durable within this bound before SQL.
pub(super) const MAX_OUTPUT_BYTES: u64 = 65_536;

/// Canonical bundle bound. The retained preview envelope escapes the bundle
/// as a JSON string, so this keeps it inside the 96 KiB envelope column.
pub(super) const MAX_BUNDLE_BYTES: usize = 49_152;

/// Read the retained contract of an ordinary asset task, if `id` is one: a
/// local-preview invocation with its asset pin, every declared write and no
/// other route's pins. The pin, its digest and the declaration must agree.
pub(super) fn read(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<AssetOutputContract>, Error> {
    if id.run != RUN {
        return Ok(None);
    }
    let Some(row) = tx.query_opt(
        "SELECT required_outputs, output_contract,
                NOT once_only AND scope_count > 0 AND NOT gated_dispatch
                AND placement IS NULL AND ordinary_retry_delay_ms IS NULL AND NOT retry_safe
                AND capture_contract IS NULL AND consumption_contract IS NULL
                AND protected_binding IS NULL AND protected_consumption IS NULL
                AND NOT named_only AND named_returns IS NULL AND deadline_at_ms IS NULL
                AND NOT checkpoint_v1 AND definition = revision
         FROM flow_native_v1.invocation
         WHERE (run, revision, task) = ($1, $2, $3) AND starts_with(required_outputs, $4::text)",
        &[&id.run, &id.revision, &id.task, &PIN_PREFIX],
    )?
    else {
        return Ok(None);
    };
    let raw: &str = row.try_get(0)?;
    let digest: &str = row.try_get(1)?;
    if !row.try_get::<_, bool>(2)? {
        return Err(Error::Invariant);
    }
    let contract = AssetOutputContract::parse(raw).map_err(|_| Error::Invariant)?;
    let writes = contract.writes(NAMESPACE).map_err(|_| Error::Invariant)?;
    if contract.canonical_json() != raw
        || contract.digest() != digest
        || !write_scope::matches_declaration(tx, id, Some(&writes))?
    {
        return Err(Error::Invariant);
    }
    Ok(Some(contract))
}

/// Whether the local graph has any ordinary asset task.
pub(super) fn present(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                WHERE run = $1 AND starts_with(required_outputs, $2::text))",
            &[&RUN, &PIN_PREFIX],
        )?
        .try_get(0)?)
}

/// Every output is a materialization in the local CAS of the preview
/// workspace, with no returned value. Recognition alone grants nothing.
pub(super) fn local_outputs(bundle: &ResultBundle) -> Option<Vec<&ArtifactRef>> {
    let ProposedOutcome::Succeeded {
        returned: None,
        outputs,
        ..
    } = bundle.proposal()
    else {
        return None;
    };
    if bundle.workspace() != NAMESPACE
        || outputs.is_empty()
        || (bundle.materialized_outputs().is_none()
            && bundle.checked_materialized_outputs().is_none())
    {
        return None;
    }
    outputs
        .iter()
        .map(|output| match &output.coverage {
            Coverage::Materialized(reference)
                if reference.workspace_id() == NAMESPACE
                    && reference.local_blob_name().is_some() =>
            {
                Some(reference)
            }
            _ => None,
        })
        .collect()
}

/// The exact retained contract matches this completion's bundle: declared
/// slots, completeness, and checks naming this commit's own outputs.
pub(super) fn matches_success(
    contract: &AssetOutputContract,
    bundle: &ResultBundle,
    commit: &str,
) -> bool {
    bundle.canonical_bytes().len() <= MAX_BUNDLE_BYTES
        && local_outputs(bundle).is_some_and(|references| {
            references
                .iter()
                .try_fold(0u64, |total, r| total.checked_add(r.byte_count()))
                .is_some_and(|total| total <= MAX_OUTPUT_BYTES)
        })
        && contract.matches(bundle, commit)
}

/// An asset task fails with the redacted failure or a resource failure; in
/// an object graph also with an object input stage (read or decode).
pub(super) fn matches_failure(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    digest: &str,
) -> Result<bool, Error> {
    Ok(matches_scalar_failure(digest)
        || (ordinary_object::read(tx, deployment)?.is_some()
            && ordinary_object::matches_failure(digest)))
}

/// Validate one completion of an asset task against its retained contract.
/// A success must use the verified local-asset route.
pub(super) fn validate_completion(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    contract: &AssetOutputContract,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    verified: bool,
) -> Result<(), Error> {
    let head = placement::read_head_state(tx)?;
    let valid = deployment.namespace == NAMESPACE
        && head.revision.is_none()
        && !head.installed_preview
        && match completion.status {
            OutcomeStatus::Failed => {
                !verified
                    && bundle.is_none()
                    && matches_failure(tx, deployment, &completion.outcome)?
            }
            OutcomeStatus::Succeeded => {
                verified
                    && bundle.is_some_and(|bundle| {
                        bundle.outcome_digest() == completion.outcome
                            && matches_success(contract, bundle, &completion.commit)
                    })
            }
        };
    if !valid {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

/// Decode an accepted asset bundle read back from the retained acceptance.
pub(super) fn decode_accepted(
    bytes: &[u8],
    digest: &str,
    contract: &AssetOutputContract,
    commit: &str,
) -> Result<ResultBundle, Error> {
    let bundle = ResultBundle::parse(bytes).map_err(|_| Error::Invariant)?;
    if bundle.canonical_bytes() != bytes
        || bundle.outcome_digest() != digest
        || !matches_success(contract, &bundle, commit)
    {
        return Err(Error::Invariant);
    }
    Ok(bundle)
}

#[cfg(target_os = "linux")]
mod plan {
    use super::*;
    use flow_model::{
        ordinary_object::ObjectPlan,
        preview_submission::{PreviewSubmission, validate_asset_preview_plan},
    };
    use flow_store::native_task::{
        OrdinaryAssetTasks,
        local_preview::{
            OrdinaryInputBindings, ROUTE_TASKS, TaskSnapshot, artifact_output_contract,
        },
    };
    use std::collections::BTreeMap;

    /// Validate a complete plan and return the local-CAS object descriptor
    /// pins, if any. Asset tasks pin their own contract, take no classified
    /// retry and keep the default loss hold; every other task shares the
    /// object or local-bytes pin.
    fn validate_plan(
        deployment: &Deployment,
        storage: ManagedObjectStorage,
        tasks: &[PreviewSubmission<'_>],
        objects: Option<&ObjectPlan>,
        assets: &OrdinaryAssetTasks,
    ) -> Result<Option<(String, Vec<u8>)>, Error> {
        let contracts = assets
            .iter()
            .map(|(task, contract)| (task.clone(), contract.digest()))
            .collect();
        validate_asset_preview_plan(tasks, &contracts)?;
        // An asset graph keeps the specialized 64-task route bound.
        validate(deployment.namespace == NAMESPACE && tasks.len() <= ROUTE_TASKS as usize)?;
        let mut shared = None;
        for task in tasks {
            let invocation = task.invocation;
            validate(invocation.id.run == RUN)?;
            if assets.contains_key(&invocation.id.task) {
                validate(task.retry.is_none() && invocation.loss_policy == LossPolicy::Hold)?;
            } else {
                // The runner-managed placement retry is not part of this route.
                validate(
                    task.retry.is_none()
                        && *shared.get_or_insert(&invocation.output_contract)
                            == &invocation.output_contract,
                )?;
            }
        }
        let Some(objects) = objects else {
            // Asset outputs need the local artifact store, so other tasks use
            // the local-bytes contract; an all-asset plan has no shared pin.
            validate(shared.is_none_or(|digest| *digest == artifact_output_contract()))?;
            return Ok(None);
        };
        // Asset blobs are verified in the runner's local CAS; a configured
        // bucket is not part of this route.
        validate(storage == ManagedObjectStorage::LocalCas)?;
        let (digest, bytes) = ordinary_object::local_cas_pins(objects)?;
        validate(
            shared == Some(&digest)
                && objects.outputs.keys().all(|name| {
                    !assets.contains_key(name)
                        && tasks.iter().any(|t| t.invocation.id.task == *name)
                }),
        )?;
        Ok(Some((digest, bytes)))
    }

    impl PostgresTasks {
        /// Install one fresh ordinary graph with its asset contracts, declared
        /// write scopes and (optionally) local-CAS object descriptor map
        /// atomically. No task can dispatch before the whole plan commits.
        /// Placement, retries, joins, cutoffs and linked reruns are not part
        /// of this route.
        pub fn submit_local_asset_plan(
            &mut self,
            tasks: &[PreviewSubmission<'_>],
            objects: Option<&ObjectPlan>,
            inputs: Option<&OrdinaryInputBindings>,
            assets: &OrdinaryAssetTasks,
        ) -> Result<(), Error> {
            let pins = validate_plan(
                &self.deployment,
                self.object_storage,
                tasks,
                objects,
                assets,
            )?;
            let mut declared = BTreeMap::new();
            for (task, contract) in assets {
                let writes = contract
                    .writes(&self.deployment.namespace)
                    .map_err(|_| Rejection::Invalid)?;
                declared.insert(task.as_str(), (writes, contract.canonical_json()));
            }
            self.command(|tx| {
                local_preview::prepare_fresh_plan(tx, &self.deployment)?;
                if placement::lock_head(tx, false)?.is_some()
                    || local_preview::has_link(tx)?
                    || ordinary_object::exists(tx)?
                {
                    return Err(Rejection::Conflict.into());
                }
                for task in tasks {
                    let pin = declared.get(task.invocation.id.task.as_str());
                    if !placement::submit_bound_in(
                        tx,
                        task.invocation,
                        None,
                        task.predecessors,
                        pin.map(|(writes, _)| writes),
                        pin.map(|(_, raw)| raw.as_str()),
                        Some(placement::CompletionPin::PreviewRetry(None)),
                    )? {
                        return Err(Rejection::Conflict.into());
                    }
                }
                let revision = &tasks[0].invocation.id.revision;
                if let Some((digest, bytes)) = &pins {
                    ordinary_object::insert_plan_row(tx, revision, digest, bytes)?;
                }
                local_preview::ordinary_inputs::pin(tx, &self.deployment, revision, inputs)
            })
        }

        /// Verify the retained graph, object pins, inputs and every asset
        /// contract in one snapshot without registering, requeueing or
        /// granting a fence, and return the same read-only cut.
        pub fn verify_local_asset_plan(
            &self,
            tasks: &[PreviewSubmission<'_>],
            objects: Option<&ObjectPlan>,
            inputs: Option<&OrdinaryInputBindings>,
            assets: &OrdinaryAssetTasks,
        ) -> Result<Vec<TaskSnapshot>, Error> {
            let pins = validate_plan(
                &self.deployment,
                self.object_storage,
                tasks,
                objects,
                assets,
            )?;
            self.inspect_preview(|tx| {
                if placement::read_head(tx)?.is_some() || local_preview::has_link(tx)? {
                    return Err(Rejection::Conflict.into());
                }
                let retained = ordinary_object::read(tx, &self.deployment)?;
                let revision = &tasks[0].invocation.id.revision;
                match (&pins, &retained) {
                    (None, None) => {}
                    (Some((digest, bytes)), Some(plan))
                        if plan.matches_local_pins(revision, digest, bytes) => {}
                    _ => return Err(Rejection::Conflict.into()),
                }
                local_preview::ordinary_inputs::verify(
                    tx,
                    &self.deployment,
                    retained.as_ref(),
                    inputs,
                )?;
                let snapshot = local_preview::read_tasks_with_objects(
                    tx,
                    &self.deployment,
                    None,
                    retained.as_ref(),
                )?;
                if snapshot.len() != tasks.len()
                    || snapshot.iter().any(|task| task.terminal_rule.is_some())
                {
                    return Err(Rejection::Conflict.into());
                }
                for task in tasks {
                    let id = &task.invocation.id;
                    match assets.get(&id.task) {
                        None => ordinary_retry::verify_preview_pins_with_cutoff(
                            tx,
                            task.invocation,
                            task.predecessors,
                            None,
                            None,
                            None,
                        )?,
                        Some(contract) => {
                            let stored = read_invocation(tx, id, false)?.ok_or(Rejection::Stale)?;
                            if !stored.matches_submission(*task)
                                || stored.placement.is_some()
                                || read(tx, id)?.as_ref() != Some(contract)
                            {
                                return Err(Rejection::Conflict.into());
                            }
                        }
                    }
                }
                Ok(snapshot)
            })
        }

        /// The retained contract of an ordinary asset task, if `task` is one.
        pub fn local_asset_contract(
            &self,
            task: &str,
        ) -> Result<Option<AssetOutputContract>, Error> {
            validate(valid_key(task))?;
            self.inspect_preview(|tx| {
                let Some(row) = tx.query_opt(
                    "SELECT revision FROM flow_native_v1.invocation WHERE run = $1 AND task = $2",
                    &[&RUN, &task],
                )?
                else {
                    return Ok(None);
                };
                read(
                    tx,
                    &InvocationId {
                        run: RUN.into(),
                        revision: row.try_get(0)?,
                        task: task.into(),
                    },
                )
            })
        }
    }
}
