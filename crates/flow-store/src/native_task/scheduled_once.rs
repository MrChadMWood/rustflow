//! Declared once-only scopes on schedule-admitted ordinary roots.
//!
//! A schedule occurrence is admitted as a `trigger-run-v1:` invocation before
//! any owner resolves its plan. The trusted owner binds the occurrence's
//! complete resolved once scopes before the first claim, in one native
//! transaction, so a claim retains the same once guards, write reservation
//! and recovery hold as the unconfigured ordinary once route. The scopes are
//! a deterministic function of the pinned catalog cut and the occurrence, so
//! a later binding attempt must match exactly. Binding grants no dispatch,
//! and nothing here repeats or releases an earlier attempt.
use super::*;
use flow_model::{
    native_task::TRIGGER_RUN_PREFIX,
    once_admission::OnceAdmission,
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{WriteScope, WriteSet},
};

/// Run prefix of the one deliberate replacement of a scheduled once root.
/// The replacement keeps the original's revision and task name.
pub const SCHEDULED_REPEAT_PREFIX: &str = "trigger-repeat-v1:";

/// Retained once admission that overlaps a resolved occurrence scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduledOnceScope {
    /// No attempt has been admitted for any overlapping scope.
    Open,
    /// An attempt of `invocation` retains an overlapping once admission.
    /// `held` means its outcome is unresolved and its exclusion is unreleased
    /// or released without settlement; otherwise it was accepted or the
    /// exclusion was released without a repeat.
    Retained {
        invocation: InvocationId,
        attempt: String,
        state: RetainedOnceState,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetainedOnceState {
    /// Dispatched and still running under its lease.
    Running,
    /// Unresolved recovery hold; exclusion is still reserved.
    Held,
    /// Unresolved outcome whose exclusion an operator released without repeat.
    Released,
    /// An accepted outcome (success, failure or reconciled result).
    Accepted,
}

/// The derived replacement identity for a scheduled once original.
pub fn scheduled_replacement_id(original: &InvocationId) -> Option<InvocationId> {
    let suffix = original.run.strip_prefix(TRIGGER_RUN_PREFIX)?;
    Some(InvocationId {
        run: format!("{SCHEDULED_REPEAT_PREFIX}{suffix}"),
        revision: original.revision.clone(),
        task: original.task.clone(),
    })
}

/// The scheduled original of a derived replacement identity.
pub(super) fn scheduled_original_id(replacement: &InvocationId) -> Option<InvocationId> {
    let suffix = replacement.run.strip_prefix(SCHEDULED_REPEAT_PREFIX)?;
    Some(InvocationId {
        run: format!("{TRIGGER_RUN_PREFIX}{suffix}"),
        revision: replacement.revision.clone(),
        task: replacement.task.clone(),
    })
}

impl SqliteTaskStore {
    /// Bind the complete resolved once scopes of one schedule-admitted
    /// ordinary root before its first claim. Exact replay is accepted; any
    /// other scope set, a claimed root or a different route conflicts.
    pub fn bind_scheduled_once(
        &mut self,
        invocation: &Invocation,
        writes: &WriteSet,
    ) -> Result<()> {
        let id = &invocation.id;
        require(
            invocation.is_valid()
                && id.run.starts_with(TRIGGER_RUN_PREFIX)
                && invocation.loss_policy == LossPolicy::Hold
                && writes.namespace().as_str() == self.deployment.namespace
                && writes
                    .scopes()
                    .iter()
                    .all(|scope| matches!(scope, WriteScope::Asset { .. }))
                && OnceAdmission::for_writes(writes).is_ok(),
        )?;
        self.write(|tx, _| {
            let stored = read_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            if stored.invocation != *invocation || !schedule_root(tx, id)? {
                return Err(Rejection::Conflict.into());
            }
            let (once_only, gated, scope_count, binding): (bool, bool, i64, bool) = tx.query_row(
                "SELECT once_only, gated_dispatch, scope_count,
                    protected_binding IS NOT NULL OR consumption_contract IS NOT NULL
                    OR required_outputs IS NOT NULL OR capture_contract IS NOT NULL
                 FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![id.run, id.revision, id.task],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
            if once_only {
                return if !gated && write_scope::matches_declaration(tx, id, Some(writes))? {
                    Ok(())
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            if gated
                || binding
                || scope_count != 0
                || stored.state != "ready"
                || stored.epoch != 0
                || stored.retry.is_some()
                || stored.predecessors != "[]"
                || !write_scope::matches_declaration(tx, id, None)?
            {
                return Err(Rejection::Conflict.into());
            }
            if tx.execute(
                "UPDATE invocation SET once_only = 1, scope_count = ?4
                 WHERE (run, revision, task) = (?1, ?2, ?3) AND state = 'ready' AND epoch = 0
                   AND once_only = 0 AND scope_count = 0",
                params![id.run, id.revision, id.task, writes.scopes().len() as i64],
            )? != 1
            {
                return Err(CommandError::Format);
            }
            write_scope::declare(tx, id, writes)
        })
    }

    /// Passive read of the retained once admission overlapping `writes`.
    /// The first overlapping guard in canonical order is reported.
    pub fn scheduled_once_scope(&self, writes: &WriteSet) -> Result<ScheduledOnceScope> {
        require(
            writes.namespace().as_str() == self.deployment.namespace
                && OnceAdmission::for_writes(writes).is_ok(),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let scope = retained_scope(&tx, writes)?;
        tx.commit()?;
        Ok(scope)
    }

    /// The recorded, not yet used deliberate repeat of one held scheduled
    /// once original. Listing grants nothing; only the native reservation of
    /// the recorded replacement and a fresh gate grant may dispatch.
    pub fn pending_scheduled_once_repeat(
        &self,
        original: &InvocationId,
    ) -> Result<Option<OnceRecoveryRequest>> {
        require(original.is_valid() && original.run.starts_with(TRIGGER_RUN_PREFIX))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let Some(audit) =
            super::once_recovery::read_audit(&tx, &self.deployment.namespace, original)?
        else {
            return Ok(None);
        };
        let used: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM once_recovery_use WHERE hold_generation = ?1)",
            [audit.original.summary.generation],
            |row| row.get(0),
        )?;
        tx.commit()?;
        let derived = scheduled_replacement_id(original);
        Ok((!used
            && matches!(audit.action, OnceRecoveryAction::DeliberateRepeat { .. })
            && derived.as_ref() == Some(&audit.replacement))
        .then_some(audit))
    }

    /// Definitively cancel, before any dispatch, one schedule-admitted
    /// ordinary root whose resolved once scope another invocation already
    /// retains. Such a root can never claim: its occurrence would otherwise
    /// keep its schedule's admission slot closed. The check and the
    /// cancellation share one native write transaction; a root that was ever
    /// claimed, is not bound to exactly `writes`, or whose scope is open or
    /// retained only by itself, is refused.
    /// An exact replay of a completed cancellation returns the same blocker.
    pub fn cancel_scheduled_once_conflict(
        &mut self,
        invocation: &Invocation,
        writes: &WriteSet,
    ) -> Result<ScheduledOnceScope> {
        let id = &invocation.id;
        require(
            invocation.is_valid()
                && id.run.starts_with(TRIGGER_RUN_PREFIX)
                && writes.namespace().as_str() == self.deployment.namespace
                && OnceAdmission::for_writes(writes).is_ok(),
        )?;
        self.write(|tx, _| {
            let stored = read_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            if stored.invocation != *invocation || !schedule_root(tx, id)? {
                return Err(Rejection::Conflict.into());
            }
            // The root's own once declaration must already be bound, so the
            // cancelled root durably records the scope that refused it.
            let (once_only, gated): (bool, bool) = tx.query_row(
                "SELECT once_only, gated_dispatch FROM invocation
                 WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![id.run, id.revision, id.task],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            if !once_only || gated || !write_scope::matches_declaration(tx, id, Some(writes))? {
                return Err(Rejection::Conflict.into());
            }
            let blocker = retained_scope(tx, writes)?;
            match &blocker {
                ScheduledOnceScope::Retained { invocation, .. } if invocation != id => (),
                _ => return Err(Rejection::Conflict.into()),
            }
            let attempts: i64 = tx.query_row(
                "SELECT count(*) FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![id.run, id.revision, id.task],
                |row| row.get(0),
            )?;
            match (stored.state.as_str(), stored.epoch, attempts) {
                ("cancelled", 0, 0) => Ok(blocker),
                ("ready", 0, 0) => {
                    if tx.execute(
                        "UPDATE invocation SET state = 'cancelled'
                         WHERE (run, revision, task) = (?1, ?2, ?3) AND state = 'ready' AND epoch = 0",
                        params![id.run, id.revision, id.task],
                    )? != 1
                    {
                        return Err(CommandError::Format);
                    }
                    Ok(blocker)
                }
                _ => Err(Rejection::Conflict.into()),
            }
        })
    }

    /// Whether this schedule-admitted root was cancelled before any dispatch.
    pub fn scheduled_root_cancelled(&self, id: &InvocationId) -> Result<bool> {
        require(id.is_valid() && id.run.starts_with(TRIGGER_RUN_PREFIX))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let cancelled = tx
            .query_row(
                "SELECT state = 'cancelled' AND epoch = 0
                 FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![id.run, id.revision, id.task],
                |row| row.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false);
        tx.commit()?;
        Ok(cancelled)
    }
}

/// The first retained once admission overlapping `writes`, in canonical order.
fn retained_scope(tx: &Connection, writes: &WriteSet) -> Result<ScheduledOnceScope> {
    let mut found = None;
    for (kind, name, slice) in write_scope::keys(writes) {
        if kind != "asset" {
            return Err(Rejection::Invalid.into());
        }
        let row = tx
            .query_row(
                "SELECT a.run, a.revision, a.task, g.attempt, a.state, i.state
                 FROM once_guard g JOIN attempt a ON a.id = g.attempt
                 JOIN invocation i ON (i.run, i.revision, i.task) = (a.run, a.revision, a.task)
                 WHERE g.asset = ?1 AND (g.slice = ?2 OR g.slice = '' OR ?2 = '')
                 ORDER BY g.asset, g.slice LIMIT 1",
                params![name, slice],
                |row| {
                    Ok((
                        read_id(row)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                    ))
                },
            )
            .optional()?;
        if let Some(row) = row {
            found = Some(row);
            break;
        }
    }
    let scope = match found {
        None => ScheduledOnceScope::Open,
        Some((invocation, attempt, attempt_state, state)) => {
            let state = match (state.as_str(), attempt_state.as_str()) {
                ("accepted", _) => RetainedOnceState::Accepted,
                ("claimed", "dispatch") => RetainedOnceState::Running,
                ("held" | "cancel_held", _) if released_without_repeat(tx, &invocation)? => {
                    RetainedOnceState::Released
                }
                ("held" | "cancel_held", _) => RetainedOnceState::Held,
                _ => return Err(CommandError::Format),
            };
            ScheduledOnceScope::Retained {
                invocation,
                attempt,
                state,
            }
        }
    };
    Ok(scope)
}

/// A trigger run admitted by a registered ordinary daily schedule.
fn schedule_root(tx: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM trigger_logical_run l
            JOIN daily_schedule_admission a USING (trigger_key, request_key)
            WHERE l.run_id = ?1)",
        [&id.run],
        |row| row.get(0),
    )?)
}

/// An operator released this unresolved hold's exclusion without a repeat.
pub(super) fn released_without_repeat(tx: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM write_reservation r
            JOIN hold_release h ON h.hold_generation = r.generation
            WHERE (r.run, r.revision, r.task) = (?1, ?2, ?3) AND r.epoch = 1 AND r.released = 1)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

/// Exact scheduled once root on the ungated route.
pub(super) fn is_scheduled_once(tx: &Connection, id: &InvocationId) -> Result<bool> {
    if !id.run.starts_with(TRIGGER_RUN_PREFIX) {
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
