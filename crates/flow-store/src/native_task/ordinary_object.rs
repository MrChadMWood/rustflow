//! Immutable SQLite pins for the ordinary object-return preview.

use super::{local_preview, *};
use flow_model::{
    ordinary_object::{ObjectCodec, ObjectFailure, ObjectPlan},
    preview_submission::{
        PreviewSubmission, TerminalRule, TerminalRules, validate_checkpoint_preview_plan,
        validate_preview_plan,
    },
    result_bundle::ResultBundle,
};
use std::collections::BTreeMap;

pub(super) const MAX_PLAN_BYTES: usize = 65_536;

pub(super) struct RetainedPlan {
    pub revision: String,
    pub digest: String,
    pub objects: ObjectPlan,
    pub linked: bool,
    bytes: Vec<u8>,
}

impl SqliteTaskStore {
    /// Install one fresh ordinary graph and its complete object descriptor map.
    /// No task can dispatch before both are committed.
    pub fn submit_local_object_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<()> {
        self.submit_local_object_plan_with_environment(tasks, objects, None)
    }

    /// Install the plan and optional launch diagnostics in the same transaction.
    pub fn submit_local_object_plan_with_environment(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        environment: Option<&local_preview::PreviewEnvironment>,
    ) -> Result<()> {
        self.submit_local_object_plan_with_inputs(tasks, objects, environment, None)
    }

    #[doc(hidden)]
    pub fn submit_local_object_plan_with_inputs(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        environment: Option<&local_preview::PreviewEnvironment>,
        inputs: Option<&local_preview::OrdinaryInputBindings>,
    ) -> Result<()> {
        self.submit_local_object_schedule(
            tasks,
            objects,
            environment,
            inputs,
            &TerminalRules::new(),
            &BTreeMap::new(),
        )
    }

    /// Install a fresh unconfigured object graph with optional control-only
    /// `all_done` joins or absolute Unix-ms task cutoffs, in the same
    /// transaction as its descriptor map. A join receives no result data and
    /// settles on each parent's accepted object or scalar success or its
    /// definitive (scalar or object stage) failure. A cutoff bounds admission
    /// and acceptance, including managed staging; it is not a lease, exchange
    /// or staging budget. As on the scalar route, one plan does not combine
    /// joins with cutoffs.
    #[doc(hidden)]
    pub fn submit_local_object_schedule(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        environment: Option<&local_preview::PreviewEnvironment>,
        inputs: Option<&local_preview::OrdinaryInputBindings>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<()> {
        let (digest, bytes) = validate_request(&self.deployment, tasks, objects, None)?;
        validate_schedule(tasks, rules, deadlines)?;
        self.write(|tx, deployment| {
            local_preview::require_fresh(tx)?;
            for task in tasks {
                Self::prepare_bound_submission(
                    task.invocation,
                    None,
                    task.predecessors,
                    None,
                    None,
                    Some(placement::CompletionPin::FreshPreview(task.retry)),
                )?(tx, deployment)?;
            }
            insert(tx, &tasks[0].invocation.id.revision, &digest, &bytes)?;
            let revision = &tasks[0].invocation.id.revision;
            for (task, rule) in rules {
                tx.execute(
                    "INSERT INTO preview_all_done (run, revision, task, rule) VALUES (?1, ?2, ?3, ?4)",
                    params![local_preview::RUN, revision, task, *rule as i32],
                )?;
            }
            for (task, deadline) in deadlines {
                if tx.execute(
                    "UPDATE invocation SET deadline_at_ms = ?4 WHERE (run, revision, task) = (?1, ?2, ?3)",
                    params![local_preview::RUN, revision, task, deadline],
                )? != 1
                {
                    return Err(CommandError::Format);
                }
            }
            if let Some(environment) = environment {
                environment.insert(tx, &tasks[0].invocation.id.revision, tasks.len())?;
            }
            super::ordinary_inputs::pin(tx, &tasks[0].invocation.id.revision, inputs)?;
            Ok(())
        })
    }

    /// Verify exact graph and descriptor pins in one active snapshot. This does
    /// not register, requeue, read object bytes, or grant a fence.
    pub fn verify_local_object_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<()> {
        self.verify_local_object_plan_with_inputs(tasks, objects, None)
    }

    #[doc(hidden)]
    pub fn verify_local_object_plan_with_inputs(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        inputs: Option<&local_preview::OrdinaryInputBindings>,
    ) -> Result<()> {
        self.verify_local_object_schedule(
            tasks,
            objects,
            inputs,
            &TerminalRules::new(),
            &BTreeMap::new(),
        )
    }

    /// Verify the retained graph, descriptor map, join rules and exact cutoff
    /// presence and values in one snapshot. Omitting a retained pin conflicts.
    #[doc(hidden)]
    pub fn verify_local_object_schedule(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        inputs: Option<&local_preview::OrdinaryInputBindings>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<()> {
        let (digest, bytes) = validate_request(&self.deployment, tasks, objects, None)?;
        validate_schedule(tasks, rules, deadlines)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        if super::keyed_children::present(&tx)? {
            return Err(Rejection::Conflict.into());
        }
        let retained = read(&tx)?.ok_or(Rejection::Conflict)?;
        let read = Self::read_preview_with_inputs(&tx, None, now(&tx)?)?;
        if !retained.matches_pins(&tasks[0].invocation.id.revision, &digest, &bytes)
            || read.tasks.len() != tasks.len()
            || read.inputs.as_ref() != inputs
            || !read
                .tasks
                .iter()
                .filter_map(|task| task.terminal_rule.map(|rule| (&task.name, rule)))
                .eq(rules.iter().map(|(name, &rule)| (name, rule)))
        {
            return Err(Rejection::Conflict.into());
        }
        for task in tasks {
            let name = &task.invocation.id.task;
            preview_retry::verify_scheduled_pins(
                &tx,
                task.invocation,
                task.predecessors,
                task.retry,
                rules.contains_key(name),
                deadlines.get(name).copied(),
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

/// Joins are control-only `all_done` tasks with at least one parent, no
/// retry and no bound inputs; cutoffs name existing hold-policy tasks. The
/// combined plan keeps the scalar route's exclusion of joins with cutoffs.
fn validate_schedule(
    tasks: &[PreviewSubmission<'_>],
    rules: &TerminalRules,
    deadlines: &BTreeMap<String, i64>,
) -> Result<()> {
    let empty = local_preview::input_bindings_digest(&BTreeMap::new())?;
    require(
        rules.len() <= tasks.len()
            && (rules.is_empty() || deadlines.is_empty())
            && deadlines.len() <= tasks.len(),
    )?;
    require(rules.iter().all(|(join, rule)| {
        *rule == TerminalRule::AllDone
            && tasks.iter().any(|task| {
                task.invocation.id.task == *join
                    && !task.predecessors.is_empty()
                    && task.invocation.inputs == empty
                    && task.retry.is_none()
            })
    }))?;
    require(deadlines.iter().all(|(key, deadline)| {
        *deadline > 0
            && tasks.iter().any(|task| {
                task.invocation.id.task == *key && task.invocation.loss_policy == LossPolicy::Hold
            })
    }))
}

pub(super) fn insert(tx: &Connection, revision: &str, digest: &str, bytes: &[u8]) -> Result<()> {
    tx.execute(
        "INSERT INTO preview_object_plan VALUES (1, ?1, ?2, ?3)",
        params![revision, digest, bytes],
    )?;
    Ok(())
}

pub(super) fn validate_request(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    objects: &ObjectPlan,
    checkpoint_root: Option<&InvocationId>,
) -> Result<(String, Vec<u8>)> {
    match checkpoint_root {
        Some(root) => validate_checkpoint_preview_plan(tasks, root)?,
        None => validate_preview_plan(tasks)?,
    }
    require(deployment.namespace == local_preview::NAMESPACE && objects.is_valid())?;
    let digest = objects.digest();
    require(tasks.iter().all(|task| {
        task.invocation.id.run == local_preview::RUN && task.invocation.output_contract == digest
    }))?;
    require(
        objects
            .outputs
            .keys()
            .all(|name| tasks.iter().any(|task| task.invocation.id.task == *name)),
    )?;
    let bytes = serde_json::to_vec(objects).map_err(|_| Rejection::Invalid)?;
    require(bytes.len() <= MAX_PLAN_BYTES)?;
    Ok((digest, bytes))
}

pub(super) fn read(conn: &Connection) -> Result<Option<RetainedPlan>> {
    let row = conn
        .query_row(
            "SELECT revision, digest, CASE WHEN length(plan) <= ?1 THEN plan END,
                (SELECT namespace FROM deployment WHERE singleton = 1)
             FROM preview_object_plan WHERE singleton = 1",
            [MAX_PLAN_BYTES as i64],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<Vec<u8>>>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((revision, digest, bytes, namespace)) = row else {
        let linked: bool = conn.query_row(
            "SELECT preview_rerun_digest IS NOT NULL OR EXISTS (SELECT 1 FROM preview_rerun_link)
             FROM deployment WHERE singleton = 1",
            [],
            |row| row.get(0),
        )?;
        if !linked {
            return Ok(None);
        }
        let link = super::preview_rerun_target::read_link(conn)?.ok_or(CommandError::Format)?;
        if link.objects.is_none() {
            // A legacy link cannot strip the decoder contract from an
            // existing managed graph, even if its own marker is consistent.
            let incompatible: bool = conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM invocation WHERE output_contract NOT IN (?1, ?2))",
                params![
                    local_preview::output_contract(),
                    local_preview::artifact_output_contract()
                ],
                |row| row.get(0),
            )?;
            if incompatible {
                return Err(CommandError::Format);
            }
            return Ok(None);
        }
        super::preview_rerun_target::validate_link_graph(conn, &link)?;
        let revision = link.revision().map_err(|_| CommandError::Format)?;
        let objects = link.objects.ok_or(CommandError::Format)?;
        return Ok(Some(RetainedPlan {
            revision,
            digest: objects.digest(),
            objects,
            linked: true,
            bytes: vec![],
        }));
    };
    if conn.query_row(
        "SELECT preview_rerun_digest IS NOT NULL OR EXISTS (SELECT 1 FROM preview_rerun_link)
                       FROM deployment WHERE singleton = 1",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(CommandError::Format);
    }
    let bytes = bytes.ok_or(CommandError::Format)?;
    let objects: ObjectPlan = serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
    if namespace != local_preview::NAMESPACE
        || !valid_digest(&revision)
        || !objects.is_valid()
        || objects.digest() != digest
        || serde_json::to_vec(&objects).map_err(|_| CommandError::Format)? != bytes
    {
        return Err(CommandError::Format);
    }
    Ok(Some(RetainedPlan {
        revision,
        digest,
        objects,
        linked: false,
        bytes,
    }))
}

pub(super) fn matches_success(bundle: &ResultBundle, codec: Option<&ObjectCodec>) -> bool {
    bundle.workspace() == local_preview::NAMESPACE
        && bundle.canonical_bytes().len() <= 512
        && match codec {
            None => bundle.is_inline_ordinary(),
            Some(codec) => super::bundle::artifact_return(bundle).is_some_and(|reference| {
                reference.workspace_id() == local_preview::NAMESPACE
                    && reference.byte_count() <= codec.max_bytes
            }),
        }
}

pub(super) fn matches_failure(digest: &str) -> bool {
    local_preview::matches_scalar_failure(digest) || ObjectFailure::from_digest(digest).is_some()
}

impl RetainedPlan {
    pub(super) fn matches_pins(&self, revision: &str, digest: &str, bytes: &[u8]) -> bool {
        !self.linked && self.revision == revision && self.digest == digest && self.bytes == bytes
    }

    pub(super) fn supports_placement(&self) -> bool {
        !self.linked
    }

    // Used by the native writer and local CAS preflight. Shape and size are
    // pinned by the stored descriptor, not by the caller's I/O budget.
    pub(super) fn codec<'a>(
        &'a self,
        conn: &Connection,
        id: &InvocationId,
    ) -> Result<Option<&'a ObjectCodec>> {
        let stored = read_invocation(conn, id)?.ok_or(Rejection::Stale)?;
        let configured = super::preview_placement::mode(conn)?;
        if super::ordinary_assets::route(conn, id)? {
            // An asset task pins its own contract in the same fresh graph;
            // it never returns an object.
            if id.revision != self.revision
                || stored.invocation.definition != self.revision
                || self.linked
                || configured.is_some()
                || super::ordinary_assets::read(conn, id)?.is_none()
            {
                return Err(CommandError::Format);
            }
            return Ok(None);
        }
        if id.run != local_preview::RUN
            || id.revision != self.revision
            || stored.invocation.definition != self.revision
            || stored.invocation.output_contract != self.digest
            || (stored.invocation.loss_policy != LossPolicy::Hold
                && !super::ordinary_deferral::reentry_root(conn, &stored)?)
            || stored.placement.is_some() != configured.is_some()
            || configured.is_some_and(|(installed, _)| {
                !self.supports_placement() || installed.graph_revision != self.revision
            })
            || (self.linked && stored.retry.is_some())
            // Joins and cutoffs belong to the fresh unconfigured graph only.
            || ((stored.all_done || stored.deadline_at_ms.is_some())
                && (self.linked || stored.placement.is_some()))
            || stored.deadline_at_ms.is_some_and(|cutoff| cutoff <= 0)
            || !preview_retry::ordinary_route(conn, id)?
        {
            return Err(CommandError::Format);
        }
        Ok(self.objects.outputs.get(&id.task))
    }
}

#[cfg(test)]
mod tests;
