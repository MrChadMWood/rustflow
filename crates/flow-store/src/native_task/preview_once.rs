//! Declared once-only (manual recovery) scopes on the unconfigured ordinary
//! scalar SQLite route. The declaration reuses the native once guards, write
//! reservations and recovery holds; it adds no retry or repeat authority.
use super::{local_preview::*, *};
use flow_model::{
    once_admission::OnceAdmission,
    preview_submission::{PreviewSubmission, TerminalRules},
    protected_admission::{WriteScope, WriteSet},
};
use std::collections::BTreeMap;

mod resolution;
pub use resolution::{OnceReconcileRequest, OnceReconciliationRecord, REPEAT_RUN, replacement_id};
pub(super) use resolution::{adopt, prepare_replacement, validate_history};

/// Complete once-only write declarations by ordinary task name.
pub type PreviewOnceScopes = BTreeMap<String, WriteSet>;

const READY_SQL: &str = "SELECT i.run, i.revision, i.task FROM invocation i
    WHERE i.run = 'local-preview-v1' AND i.once_only = 1 AND i.gated_dispatch = 0
      AND i.state = 'ready' AND i.epoch = 0 AND i.origin_required = 0
      AND NOT EXISTS (SELECT 1 FROM json_each(i.predecessors) p WHERE NOT EXISTS (
          SELECT 1 FROM accepted a WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.value)
            AND a.succeeded = 1))
    ORDER BY i.run, i.revision, i.task LIMIT ?1";

impl SqliteTaskStore {
    /// Create a fresh unconfigured scalar plan whose named tasks admit their
    /// declared asset or partition scopes at most once. A RetryPolicy is not
    /// retained for those tasks: after dispatch only operator resolution can act.
    pub fn submit_local_preview_once_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&super::local_preview::PreviewEnvironment>,
        inputs: Option<&OrdinaryInputBindings>,
        once: &PreviewOnceScopes,
    ) -> Result<()> {
        validate(&self.deployment, tasks, once)?;
        self.submit_preview_plan_inner(
            tasks,
            environment,
            &TerminalRules::new(),
            &BTreeMap::new(),
            inputs,
            Some(once),
        )
    }

    /// Compare a complete retained once plan, including every exact declared
    /// scope, in one snapshot. An edited or removed declaration is a mismatch.
    pub fn verify_local_preview_once_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        inputs: Option<&OrdinaryInputBindings>,
        once: &PreviewOnceScopes,
    ) -> Result<()> {
        validate(&self.deployment, tasks, once)?;
        self.verify_projected_once_plan(tasks, inputs, Some(once))
    }
}

pub(super) fn validate(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    once: &PreviewOnceScopes,
) -> Result<()> {
    require(deployment.namespace == NAMESPACE && !once.is_empty())?;
    let mut declared: Vec<&WriteSet> = Vec::new();
    for (name, writes) in once {
        let task = tasks
            .iter()
            .find(|task| &task.invocation.id.task == name)
            .ok_or(Rejection::Invalid)?;
        require(
            writes.namespace().as_str() == NAMESPACE
                && task.retry.is_none()
                && task.invocation.loss_policy == LossPolicy::Hold
                && task.invocation.output_contract == output_contract()
                && writes
                    .scopes()
                    .iter()
                    .all(|scope| matches!(scope, WriteScope::Asset { .. }))
                && OnceAdmission::for_writes(writes).is_ok()
                && !declared.iter().any(|other| other.overlaps(writes)),
        )?;
        declared.push(writes);
    }
    Ok(())
}

/// Whether this ordinary database holds a once-only scalar graph.
pub(super) fn graph(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1 AND once_only = 1)",
        [RUN],
        |row| row.get(0),
    )?)
}

/// Exact local-preview once invocation on the ungated route.
pub(super) fn is_preview_once(tx: &Connection, id: &InvocationId) -> Result<bool> {
    if id.run != RUN {
        return Ok(false);
    }
    Ok(tx
        .query_row(
            "SELECT once_only = 1 AND gated_dispatch = 0 AND scope_count > 0
             FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
            params![id.run, id.revision, id.task],
            |row| row.get::<_, bool>(0),
        )
        .optional()?
        .unwrap_or(false))
}

/// First-admission candidates. Claim still checks once guards and every
/// overlapping write reservation in its own transaction.
pub(super) fn ready(conn: &Connection) -> Result<Vec<InvocationId>> {
    let mut stmt = conn.prepare(READY_SQL)?;
    let ids = stmt.query_map([ROUTE_TASKS], read_id)?;
    let mut ready = Vec::new();
    for id in ids {
        let id = id?;
        if !id.is_valid() {
            return Err(CommandError::Format);
        }
        ready.push(id);
    }
    Ok(ready)
}

/// Retained declaration for one invocation, in canonical scope form.
pub(super) fn matches(
    tx: &Connection,
    id: &InvocationId,
    once: Option<&PreviewOnceScopes>,
) -> Result<bool> {
    let expected = once.and_then(|scopes| scopes.get(&id.task));
    Ok(is_preview_once(tx, id)? == expected.is_some()
        && write_scope::matches_declaration(tx, id, expected)?)
}

#[cfg(test)]
mod tests;
