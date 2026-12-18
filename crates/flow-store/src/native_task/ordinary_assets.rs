//! Ordinary `flow run` asset tasks in one fresh, unconfigured local graph.
//!
//! Each asset task pins its own [`AssetOutputContract`] (required or subset
//! outputs and named checks) with write reservations for every declared slot.
//! Every other task keeps the plan-wide contract: local bytes or scalars, or
//! the managed object descriptor map. Object and scalar returns never carry
//! asset coverage; only an asset task's accepted bundle does.

use super::{
    local_preview::{self, NAMESPACE, OrdinaryInputBindings, RUN},
    *,
};
use flow_model::{
    ordinary_object::ObjectPlan,
    preview_submission::{PreviewSubmission, validate_asset_preview_plan},
    result_bundle::AssetOutputContract,
};
use std::collections::BTreeMap;

/// Declared outputs of each asset task in an ordinary plan, by task name.
pub type OrdinaryAssetTasks = BTreeMap<String, AssetOutputContract>;

pub(super) const PIN_PREFIX: &str = r#"{"format":"asset-output-contract-v1","#;

/// Whether `id` is an ordinary asset task: a local-preview invocation with
/// its declared writes and asset pin, and no other route's pins.
pub(super) fn route(conn: &Connection, id: &InvocationId) -> Result<bool> {
    if id.run != RUN {
        return Ok(false);
    }
    Ok(conn
        .query_row(
            "SELECT once_only = 0 AND scope_count > 0 AND gated_dispatch = 0
                AND placement IS NULL AND retry_delay_ms IS NULL AND retry_safe = 0
                AND capture_contract IS NULL AND consumption_contract IS NULL
                AND protected_binding IS NULL AND protected_consumption IS NULL
                AND gated_recipe IS NULL AND combined_plan IS NULL
                AND named_returns IS NULL AND deadline_at_ms IS NULL
                AND substr(required_outputs, 1, ?4) = ?5
             FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
            params![
                id.run,
                id.revision,
                id.task,
                PIN_PREFIX.len() as i64,
                PIN_PREFIX
            ],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false))
}

/// An asset task fails with the redacted failure or a resource failure; in an
/// object graph also with an object input stage (read or decode).
pub(super) fn matches_failure(conn: &Connection, digest: &str) -> Result<bool> {
    Ok(local_preview::matches_scalar_failure(digest)
        || (ordinary_object::read(conn)?.is_some() && ordinary_object::matches_failure(digest)))
}

/// Whether the local graph has any ordinary asset task.
pub(super) fn present(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1
            AND substr(required_outputs, 1, ?2) = ?3)",
        params![RUN, PIN_PREFIX.len() as i64, PIN_PREFIX],
        |r| r.get(0),
    )?)
}

/// Read the retained contract of an ordinary asset task, if it is one.
pub(super) fn read(conn: &Connection, id: &InvocationId) -> Result<Option<AssetOutputContract>> {
    if !route(conn, id)? {
        return Ok(None);
    }
    let raw = coverage::read_contract(conn, id)?.ok_or(CommandError::Format)?;
    let contract = AssetOutputContract::parse(&raw).map_err(|_| CommandError::Format)?;
    let digest = coverage::read_digest(conn, id)?;
    let writes = contract
        .writes(NAMESPACE)
        .map_err(|_| CommandError::Format)?;
    if contract.digest() != digest || !write_scope::matches_declaration(conn, id, Some(&writes))? {
        return Err(CommandError::Format);
    }
    Ok(Some(contract))
}

/// Validate a complete plan and return the object descriptor pins, if any.
/// Asset tasks pin their own contract, take no classified retry and keep the
/// default loss hold; every other task shares the object or local-bytes pin.
fn validate(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    objects: Option<&ObjectPlan>,
    assets: &OrdinaryAssetTasks,
) -> Result<Option<(String, Vec<u8>)>> {
    let contracts = assets
        .iter()
        .map(|(task, contract)| (task.clone(), contract.digest()))
        .collect();
    validate_asset_preview_plan(tasks, &contracts)?;
    // An asset graph keeps the specialized 64-task route bound.
    require(
        deployment.namespace == NAMESPACE && tasks.len() <= local_preview::ROUTE_TASKS as usize,
    )?;
    let mut shared = None;
    for task in tasks {
        let invocation = task.invocation;
        require(invocation.id.run == RUN)?;
        if assets.contains_key(&invocation.id.task) {
            require(task.retry.is_none() && invocation.loss_policy == LossPolicy::Hold)?;
        } else {
            require(
                *shared.get_or_insert(&invocation.output_contract) == &invocation.output_contract,
            )?;
        }
    }
    let Some(objects) = objects else {
        // Asset outputs need the local artifact store, so scalar tasks use
        // the local-bytes contract; an all-asset plan has no shared pin.
        require(shared.is_none_or(|digest| *digest == local_preview::artifact_output_contract()))?;
        return Ok(None);
    };
    let digest = objects.digest();
    require(
        objects.is_valid()
            && shared == Some(&digest)
            && objects.outputs.keys().all(|name| {
                !assets.contains_key(name) && tasks.iter().any(|t| t.invocation.id.task == *name)
            }),
    )?;
    let bytes = serde_json::to_vec(objects).map_err(|_| Rejection::Invalid)?;
    require(bytes.len() <= ordinary_object::MAX_PLAN_BYTES)?;
    Ok(Some((digest, bytes)))
}

impl SqliteTaskStore {
    /// Install one fresh ordinary graph with its asset contracts, declared
    /// write scopes and (optionally) object descriptor map atomically. No
    /// task can dispatch before the whole plan is committed. Placement,
    /// retries on asset tasks, joins and cutoffs are not part of this route.
    pub fn submit_local_asset_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: Option<&ObjectPlan>,
        inputs: Option<&OrdinaryInputBindings>,
        assets: &OrdinaryAssetTasks,
    ) -> Result<()> {
        self.submit_local_asset_plan_with_environment(tasks, None, objects, inputs, assets)
    }

    /// As [`Self::submit_local_asset_plan`], also recording the observed
    /// submitting environment in the same transaction.
    pub fn submit_local_asset_plan_with_environment(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&local_preview::PreviewEnvironment>,
        objects: Option<&ObjectPlan>,
        inputs: Option<&OrdinaryInputBindings>,
        assets: &OrdinaryAssetTasks,
    ) -> Result<()> {
        let pins = validate(&self.deployment, tasks, objects, assets)?;
        let mut declared = BTreeMap::new();
        for (task, contract) in assets {
            let writes = contract
                .writes(&self.deployment.namespace)
                .map_err(|_| Rejection::Invalid)?;
            declared.insert(task.as_str(), (writes, contract.canonical_json()));
        }
        self.write(|tx, deployment| {
            local_preview::require_fresh(tx)?;
            for task in tasks {
                let pin = declared.get(task.invocation.id.task.as_str());
                Self::prepare_bound_submission(
                    task.invocation,
                    None,
                    task.predecessors,
                    pin.map(|(writes, _)| writes),
                    pin.map(|(_, raw)| raw.as_str()),
                    Some(placement::CompletionPin::FreshPreview(task.retry)),
                )?(tx, deployment)?;
            }
            let revision = &tasks[0].invocation.id.revision;
            if let Some(environment) = environment {
                environment.insert(tx, revision, tasks.len())?;
            }
            if let Some((digest, bytes)) = &pins {
                ordinary_object::insert(tx, revision, digest, bytes)?;
            }
            super::ordinary_inputs::pin(tx, revision, inputs)?;
            Ok(())
        })
    }

    /// Verify the retained graph, object pins and every asset contract in one
    /// snapshot without registering, requeueing or granting a fence.
    pub fn verify_local_asset_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: Option<&ObjectPlan>,
        inputs: Option<&OrdinaryInputBindings>,
        assets: &OrdinaryAssetTasks,
    ) -> Result<()> {
        let pins = validate(&self.deployment, tasks, objects, assets)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let retained = ordinary_object::read(&tx)?;
        match (&pins, &retained) {
            (None, None) => {}
            (Some((digest, bytes)), Some(plan))
                if plan.matches_pins(&tasks[0].invocation.id.revision, digest, bytes) => {}
            _ => return Err(Rejection::Conflict.into()),
        }
        let snapshot = Self::read_preview_with_inputs(&tx, None, now(&tx)?)?;
        if snapshot.tasks.len() != tasks.len() || snapshot.inputs.as_ref() != inputs {
            return Err(Rejection::Conflict.into());
        }
        for task in tasks {
            let id = &task.invocation.id;
            match assets.get(&id.task) {
                None => preview_retry::verify_scheduled_pins(
                    &tx,
                    task.invocation,
                    task.predecessors,
                    task.retry,
                    false,
                    None,
                )?,
                Some(contract) => {
                    let keys =
                        serde_json::to_string(task.predecessors).map_err(|_| Rejection::Invalid)?;
                    let stored = read_invocation(&tx, id)?.ok_or(Rejection::Stale)?;
                    if &stored.invocation != task.invocation
                        || stored.predecessors != keys
                        || stored.retry.is_some()
                        || read(&tx, id)?.as_ref() != Some(contract)
                    {
                        return Err(Rejection::Conflict.into());
                    }
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// The retained contract of an ordinary asset task, if `task` is one.
    pub fn local_asset_contract(&self, task: &str) -> Result<Option<AssetOutputContract>> {
        let tx = self.conn.unchecked_transaction()?;
        let revision: Option<String> = tx
            .query_row(
                "SELECT revision FROM invocation WHERE run = ?1 AND task = ?2",
                params![RUN, task],
                |r| r.get(0),
            )
            .optional()?;
        let Some(revision) = revision else {
            return Ok(None);
        };
        read(
            &tx,
            &InvocationId {
                run: RUN.into(),
                revision,
                task: task.into(),
            },
        )
    }
}

#[cfg(test)]
#[path = "ordinary_assets/tests.rs"]
mod tests;
