//! Ordinary-preview binding and explicit failure classification, independent of loss recovery.

use super::{local_preview::*, ordinary_object::RetainedPlan, *};
use flow_model::preview_submission::{
    PreviewSubmission, TerminalRule, TerminalRules, validate_checkpoint_preview_plan,
    validate_preview_plan, validate_scalar_preview_plan,
};
use std::collections::BTreeMap;

fn all_done_rules(tasks: &[String]) -> Result<TerminalRules> {
    let rules: TerminalRules = tasks
        .iter()
        .map(|name| (name.clone(), TerminalRule::AllDone))
        .collect();
    require(rules.len() == tasks.len())?;
    Ok(rules)
}

pub(super) fn stock_schema(schema: String) -> Result<String> {
    // Private SQLite schemas keep their original retry constraint. The stock
    // store also checks the retained built-in JSON plan in native transitions.
    const BASE: &str = "AND ((retry_max = 1 AND retry_exponential = 0) OR placement IS NULL)";
    const STOCK: &str = "AND ((retry_max = 1 AND retry_exponential = 0) OR placement IS NULL
             OR (run = 'local-preview-v1' AND definition = revision AND deadline_at_ms IS NULL))";
    if schema.matches(BASE).count() != 1 {
        return Err(CommandError::Format);
    }
    Ok(schema.replace(BASE, STOCK))
}

impl SqliteTaskStore {
    /// Compare the complete retained graph in one read-only snapshot.
    pub fn verify_local_preview_plan(&self, tasks: &[PreviewSubmission<'_>]) -> Result<()> {
        self.verify_local_preview_plan_with_control(tasks, &[])
    }

    /// Compare every retained invocation, predecessor set, retry policy and
    /// control rule in one snapshot. Omitting a retained rule is a mismatch.
    pub fn verify_local_preview_plan_with_control(
        &self,
        tasks: &[PreviewSubmission<'_>],
        all_done: &[String],
    ) -> Result<()> {
        self.verify_local_preview_plan_with_deadlines(tasks, all_done, &BTreeMap::new())
    }

    /// Verify the complete retained plan, including exact deadline presence and value.
    pub fn verify_local_preview_plan_with_deadlines(
        &self,
        tasks: &[PreviewSubmission<'_>],
        all_done: &[String],
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<()> {
        self.verify_local_preview_plan_with_inputs(tasks, all_done, deadlines, None)
    }

    #[doc(hidden)]
    pub fn verify_local_preview_plan_with_inputs(
        &self,
        tasks: &[PreviewSubmission<'_>],
        all_done: &[String],
        deadlines: &BTreeMap<String, i64>,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<()> {
        self.verify_local_preview_rules(tasks, &all_done_rules(all_done)?, deadlines, inputs)
    }

    #[doc(hidden)]
    pub fn verify_local_preview_rules(
        &self,
        tasks: &[PreviewSubmission<'_>],
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<()> {
        self.verify_projected_plan(tasks, rules, deadlines, None, inputs, None)
    }

    pub(super) fn verify_projected_once_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        inputs: Option<&OrdinaryInputBindings>,
        once: Option<&super::preview_once::PreviewOnceScopes>,
    ) -> Result<()> {
        self.verify_projected_plan(
            tasks,
            &TerminalRules::new(),
            &BTreeMap::new(),
            None,
            inputs,
            once,
        )
    }

    #[doc(hidden)]
    pub fn verify_local_preview_deferral_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        deadlines: &BTreeMap<String, i64>,
        expected: &InvocationId,
    ) -> Result<()> {
        require(
            tasks
                .iter()
                .any(|task| task.invocation.id == *expected && task.predecessors.is_empty()),
        )?;
        self.verify_projected_plan(
            tasks,
            &TerminalRules::new(),
            deadlines,
            Some((&self.deployment, Some(expected))),
            None,
            None,
        )
    }

    fn verify_projected_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
        deferral_scope: DeferralScope<'_>,
        inputs: Option<&OrdinaryInputBindings>,
        once: Option<&super::preview_once::PreviewOnceScopes>,
    ) -> Result<()> {
        // A checkpoint root may declare RetrySafe for re-entry only; the
        // retained route read below requires it to be the durable root.
        match deferral_scope {
            Some((_, Some(root)))
                if tasks.iter().any(|task| {
                    task.invocation.id == *root
                        && task.invocation.loss_policy == LossPolicy::RetrySafe
                }) =>
            {
                require(rules.is_empty() && deadlines.is_empty())?;
                validate_checkpoint_preview_plan(tasks, root)?;
                for task in tasks {
                    if task.invocation.id == *root {
                        validate_checkpoint_request(&self.deployment, task.invocation, task.retry)?;
                    } else {
                        validate_request(&self.deployment, task.invocation, task.retry)?;
                    }
                }
            }
            _ => validate_control_plan(&self.deployment, tasks, rules, deferral_scope.is_none())?,
        }
        validate_deadline_plan(tasks, rules, deadlines)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let placed: bool =
            tx.query_row("SELECT EXISTS (SELECT 1 FROM placement_policy)", [], |r| {
                r.get(0)
            })?;
        let read = Self::read_preview_with_inputs(&tx, deferral_scope, now(&tx)?)?;
        if placed
            || super::preview_rerun_target::read_link(&tx)?.is_some()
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
            verify_pins_inner(
                &tx,
                task.invocation,
                task.predecessors,
                task.retry,
                None,
                rules.contains_key(&task.invocation.id.task),
                deadlines.get(&task.invocation.id.task).copied(),
            )?;
            if !super::preview_once::matches(&tx, &task.invocation.id, once)? {
                return Err(Rejection::Conflict.into());
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Register a complete ordinary preview graph in one native transaction.
    /// This is creation only; resume verifies retained pins instead of submitting.
    pub fn submit_local_preview_plan(&mut self, tasks: &[PreviewSubmission<'_>]) -> Result<()> {
        self.submit_local_preview_plan_with_control(tasks, None, &[])
    }

    /// Atomically retain validated launch diagnostics with a fresh ordinary plan.
    /// The report is not an execution pin, worker compatibility check or grant.
    pub fn submit_local_preview_plan_with_environment(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: &PreviewEnvironment,
    ) -> Result<()> {
        self.submit_local_preview_plan_with_control(tasks, Some(environment), &[])
    }

    /// Create a complete ordinary graph with optional scalar all_done joins.
    /// On this route, extended retry policies require a fresh, unconfigured scalar graph.
    /// Join names form a set; each joins at least one parent and has no retry.
    /// The trusted caller must forbid data and asset bindings on join tasks.
    pub fn submit_local_preview_plan_with_control(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&PreviewEnvironment>,
        all_done: &[String],
    ) -> Result<()> {
        self.submit_local_preview_plan_with_deadlines(
            tasks,
            environment,
            all_done,
            &BTreeMap::new(),
        )
    }

    /// Create an ordinary plan with optional absolute Unix-ms cutoffs. Cutoffs
    /// require a fresh unconfigured scalar graph without all_done rules.
    /// SQLite's transaction clock decides admission and acceptance: at equality
    /// the cutoff has passed. A cutoff does not shorten retained retry backoff,
    /// retract accepted results, or attest that a dispatched body has stopped.
    pub fn submit_local_preview_plan_with_deadlines(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&PreviewEnvironment>,
        all_done: &[String],
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<()> {
        self.submit_local_preview_plan_with_inputs(tasks, environment, all_done, deadlines, None)
    }

    #[doc(hidden)]
    pub fn submit_local_preview_plan_with_inputs(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&PreviewEnvironment>,
        all_done: &[String],
        deadlines: &BTreeMap<String, i64>,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<()> {
        self.submit_local_preview_rules(
            tasks,
            environment,
            &all_done_rules(all_done)?,
            deadlines,
            inputs,
        )
    }

    #[doc(hidden)]
    pub fn submit_local_preview_rules(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&PreviewEnvironment>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<()> {
        self.submit_preview_plan_inner(tasks, environment, rules, deadlines, inputs, None)
    }

    /// Create an unconfigured scalar checkpoint plan whose root declared
    /// `RetrySafe`. The root is recorded durably with the plan, so its
    /// declaration permits only re-entry from its committed checkpoint after
    /// a lost continuation; a lost first segment stays held. No other task
    /// may declare `RetrySafe`, and the root has no inputs, retry or cutoff.
    #[doc(hidden)]
    pub fn submit_local_preview_reentry_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&PreviewEnvironment>,
        root: &InvocationId,
    ) -> Result<()> {
        require(
            tasks.iter().all(|task| {
                (task.invocation.loss_policy == LossPolicy::RetrySafe)
                    == (task.invocation.id == *root)
            }) && tasks.iter().any(|task| {
                task.invocation.id == *root
                    && task.predecessors.is_empty()
                    && task.retry.is_none()
                    && task.invocation.output_contract == output_contract()
            }),
        )?;
        self.submit_preview_plan_inner_with_root(
            tasks,
            environment,
            &TerminalRules::new(),
            &BTreeMap::new(),
            None,
            None,
            Some(root),
        )
    }

    pub(super) fn submit_preview_plan_inner(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&PreviewEnvironment>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
        inputs: Option<&OrdinaryInputBindings>,
        once: Option<&super::preview_once::PreviewOnceScopes>,
    ) -> Result<()> {
        self.submit_preview_plan_inner_with_root(
            tasks,
            environment,
            rules,
            deadlines,
            inputs,
            once,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn submit_preview_plan_inner_with_root(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&PreviewEnvironment>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
        inputs: Option<&OrdinaryInputBindings>,
        once: Option<&super::preview_once::PreviewOnceScopes>,
        reentry_root: Option<&InvocationId>,
    ) -> Result<()> {
        validate_control_plan(&self.deployment, tasks, rules, true)?;
        validate_deadline_plan(tasks, rules, deadlines)?;
        require(once.is_none() || (rules.is_empty() && deadlines.is_empty()))?;
        self.write(|tx, deployment| {
            if once.is_some()
                || environment.is_some()
                || !rules.is_empty()
                || !deadlines.is_empty()
                || tasks.iter().any(|task| {
                    task.invocation.loss_policy == LossPolicy::RetrySafe
                        || task.retry.is_some_and(|policy| policy.is_extended())
                })
            {
                require_fresh(tx)?;
            } else {
                let occupied: bool = tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM invocation) OR EXISTS (SELECT 1 FROM placement_policy)",
                    [],
                    |r| r.get(0),
                )?;
                if occupied {
                    return Err(Rejection::Conflict.into());
                }
            }
            for task in tasks {
                let writes = once.and_then(|scopes| scopes.get(&task.invocation.id.task));
                Self::prepare_bound_submission(
                    task.invocation,
                    None,
                    task.predecessors,
                    writes,
                    None,
                    Some(placement::CompletionPin::FreshPreview(task.retry)),
                )?(tx, deployment)?;
                if writes.is_some() {
                    let id = &task.invocation.id;
                    if tx.execute(
                        "UPDATE invocation SET once_only = 1 WHERE (run, revision, task) = (?1, ?2, ?3)",
                        params![id.run, id.revision, id.task],
                    )? != 1
                    {
                        return Err(CommandError::Format);
                    }
                }
            }
            for (task, rule) in rules {
                tx.execute(
                    "INSERT INTO preview_all_done (run, revision, task, rule) VALUES (?1, ?2, ?3, ?4)",
                    params![RUN, tasks[0].invocation.id.revision, task, *rule as i32],
                )?;
            }
            for (task, deadline) in deadlines {
                if tx.execute(
                    "UPDATE invocation SET deadline_at_ms = ?4 WHERE (run, revision, task) = (?1, ?2, ?3)",
                    params![RUN, tasks[0].invocation.id.revision, task, deadline],
                )? != 1 {
                    return Err(CommandError::Format);
                }
            }
            if let Some(environment) = environment {
                environment.insert(tx, &tasks[0].invocation.id.revision, tasks.len())?;
            }
            super::ordinary_inputs::pin(tx, &tasks[0].invocation.id.revision, inputs)?;
            if let Some(root) = reentry_root {
                if !super::ordinary_deferral::enabled(tx)? {
                    return Err(CommandError::Format);
                }
                tx.execute(
                    "INSERT INTO unplaced_reentry_root VALUES (1, ?1, ?2, ?3)",
                    params![root.run, root.revision, root.task],
                )?;
                Self::read_preview(tx, Some((deployment, Some(root))), now(tx)?)?;
            }
            Ok(())
        })
    }

    /// Bind the ordinary invocation, its predecessor set and optional retry
    /// policy atomically. An exact replay never installs or changes a policy.
    pub fn submit_preview_retry(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        retry: Option<RetryPolicy>,
    ) -> Result<()> {
        validate_request(&self.deployment, invocation, retry)?;
        self.submit_bound(
            invocation,
            None,
            predecessors,
            None,
            None,
            retry.map(placement::CompletionPin::PreviewRetry),
        )
    }

    /// Verify exact pins with no submission, requeue or grant of authority.
    pub fn verify_preview_retry(
        &self,
        invocation: &Invocation,
        predecessors: &[String],
        retry: Option<RetryPolicy>,
    ) -> Result<()> {
        validate_request(&self.deployment, invocation, retry)?;
        let keys =
            canonical_predecessors(&invocation.id, predecessors).ok_or(Rejection::Invalid)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        super::keyed_children::attachment(&tx)?;
        verify_pins(&tx, invocation, &keys, retry, None)?;
        tx.commit()?;
        Ok(())
    }

    /// Record a trusted, explicit failure classification for a dispatched
    /// attempt. `true` acknowledges history only, never permission to launch.
    /// `false` means a current valid fence had no remaining explicit retry.
    pub fn record_preview_retry(&mut self, fence: &Fence) -> Result<bool> {
        require(valid_fence(fence) && self.deployment.namespace == NAMESPACE)?;
        self.write(|tx, deployment| {
            let id = &fence.invocation;
            let stored = read_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            let objects = ordinary_object::read(tx)?;
            validate_ordinary_request(
                deployment, &stored.invocation, stored.retry, objects.as_ref(), false,
            )?;
            if let Some(plan) = &objects {
                plan.codec(tx, id)?;
            }
            if !ordinary_route(tx, id)? {
                return Err(Rejection::Conflict.into());
            }
            if super::preview_once::is_preview_once(tx, id)? {
                // Once-only admission forbids any automatic repeat after
                // dispatch; the caller accepts the classified failure.
                require(stored.retry.is_none())?;
                return Ok(false);
            }
            let installed = super::preview_placement::installed(tx)?.is_some();
            if stored.placement.is_some() != installed {
                return Err(Rejection::Conflict.into());
            }
            if stored.retry.is_some_and(|policy| policy.is_extended())
                && (stored.all_done || !supports_extended_retry(tx, objects.as_ref())?)
            {
                return Err(Rejection::Conflict.into());
            }
            if installed {
                if let Some(root) = super::ordinary_deferral::placed_root(tx)? {
                    Self::read_preview(tx, Some((deployment, Some(&root))), now(tx)?)?;
                } else {
                    Self::read_local_preview(tx)?;
                }
            }
            let ordinal = {
                let deferred = super::ordinary_deferral::read(tx, deployment, &stored)?.is_some();
                if !deferred && stored.epoch > 1 && super::ordinary_deferral::enabled(tx)? {
                    // Missing both witnesses cannot turn a live continuation's
                    // failure into a normal (and differently counted) retry.
                    super::ordinary_deferral::closed_prefix(tx, &stored, stored.epoch - 1, false)?;
                }
                fence.epoch - i64::from(deferred)
            };
            if fence.deployment.namespace == deployment.namespace {
                let historical = tx.query_row(
                    "SELECT f.failed_at_ms, f.eligible_at_ms FROM preview_retry_failure f
                     JOIN attempt a USING (run, revision, task, epoch)
                     WHERE (f.run, f.revision, f.task) = (?1, ?2, ?3)
                       AND f.epoch = ?4 AND a.id = ?5 AND a.worker = ?6 AND a.deployment = ?7
                       AND a.state = 'retry_failed'",
                    params![id.run, id.revision, id.task, fence.epoch, fence.attempt, fence.worker_incarnation, fence.deployment.incarnation],
                    |r| Ok((r.get(0)?, r.get::<_, i64>(1)?)),
                ).optional()?;
                if let Some((failed_at_ms, eligible_at_ms)) = historical {
                    if stored.retry.and_then(|p| p.eligible_for_retry(failed_at_ms, ordinal)) != Some(eligible_at_ms) {
                        return Err(CommandError::Format);
                    }
                    return Ok(true);
                }
            }
            let at = now(tx)?;
            active_deadline(tx, deployment, fence, at)?;
            let Some(policy) = stored.retry.filter(|policy| ordinal <= i64::from(policy.max_retries)) else {
                return Ok(false);
            };
            let eligible = policy.eligible_for_retry(at, ordinal).ok_or(CommandError::Format)?;
            if tx.execute(
                "INSERT INTO preview_retry_failure VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![id.run, id.revision, id.task, fence.epoch, at, eligible],
            )? != 1
            || tx.execute("UPDATE attempt SET state = 'retry_failed' WHERE id = ?1", [&fence.attempt])? != 1
            || tx.execute(
                "UPDATE invocation SET state = 'ready' WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![id.run, id.revision, id.task],
            )? != 1 {
                return Err(CommandError::Format);
            }
            Ok(true)
        })
    }
}

fn validate_control_plan(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    rules: &TerminalRules,
    ordinary: bool,
) -> Result<()> {
    let allow_loss_recovery = ordinary && rules.is_empty();
    if allow_loss_recovery {
        validate_scalar_preview_plan(tasks)?;
    } else {
        validate_preview_plan(tasks)?;
    }
    require(rules.len() <= tasks.len())?;
    if !rules.is_empty() {
        require(tasks[0].invocation.output_contract == output_contract())?;
        let empty = input_bindings_digest(&BTreeMap::new())?;
        for (join, rule) in rules {
            require(tasks.iter().any(|task| {
                task.invocation.id.task == *join
                    && !task.predecessors.is_empty()
                    && (!rule.is_hook() || task.invocation.inputs == empty)
                    && task.retry.is_none()
            }))?;
        }
    }
    for task in tasks {
        validate_ordinary_request(
            deployment,
            task.invocation,
            task.retry,
            None,
            allow_loss_recovery,
        )?;
    }
    Ok(())
}

fn validate_deadline_plan(
    tasks: &[PreviewSubmission<'_>],
    rules: &TerminalRules,
    deadlines: &BTreeMap<String, i64>,
) -> Result<()> {
    if deadlines.is_empty() {
        return Ok(());
    }
    require(rules.is_empty() && deadlines.len() <= tasks.len())?;
    require(
        tasks
            .iter()
            .all(|task| task.invocation.output_contract == output_contract()),
    )?;
    require(deadlines.iter().all(|(key, deadline)| {
        *deadline > 0
            && tasks.iter().any(|task| {
                task.invocation.id.task == *key && task.invocation.loss_policy == LossPolicy::Hold
            })
    }))
}

pub(super) fn verify_pins(
    tx: &Connection,
    invocation: &Invocation,
    predecessors: &[String],
    retry: Option<RetryPolicy>,
    placement: Option<&[u8]>,
) -> Result<()> {
    verify_pins_once(tx, invocation, predecessors, retry, placement, None)
}

/// Like `verify_pins`, also matching any declared once-only scope exactly.
pub(super) fn verify_pins_once(
    tx: &Connection,
    invocation: &Invocation,
    predecessors: &[String],
    retry: Option<RetryPolicy>,
    placement: Option<&[u8]>,
    once: Option<&super::preview_once::PreviewOnceScopes>,
) -> Result<()> {
    verify_pins_inner(tx, invocation, predecessors, retry, placement, false, None)?;
    if !super::preview_once::matches(tx, &invocation.id, once)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

/// Exact pins including any terminal rule and absolute cutoff, for graphs
/// whose rules and cutoffs are installed with another closed plan record.
pub(super) fn verify_scheduled_pins(
    tx: &Connection,
    invocation: &Invocation,
    predecessors: &[String],
    retry: Option<RetryPolicy>,
    all_done: bool,
    deadline_at_ms: Option<i64>,
) -> Result<()> {
    verify_pins_inner(
        tx,
        invocation,
        predecessors,
        retry,
        None,
        all_done,
        deadline_at_ms,
    )
}

fn verify_pins_inner(
    tx: &Connection,
    invocation: &Invocation,
    predecessors: &[String],
    retry: Option<RetryPolicy>,
    placement: Option<&[u8]>,
    all_done: bool,
    deadline_at_ms: Option<i64>,
) -> Result<()> {
    let keys = serde_json::to_string(predecessors).map_err(|_| Rejection::Invalid)?;
    let stored = read_invocation(tx, &invocation.id)?.ok_or(Rejection::Stale)?;
    if &stored.invocation != invocation
        || stored.predecessors != keys
        || stored.retry != retry
        || stored.placement.as_deref() != placement
        || stored.all_done != all_done
        || stored.deadline_at_ms != deadline_at_ms
        || !ordinary_route(tx, &invocation.id)?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn validate_request(
    deployment: &Deployment,
    invocation: &Invocation,
    retry: Option<RetryPolicy>,
) -> Result<()> {
    require(!retry.is_some_and(|policy| policy.is_extended()))?;
    validate_ordinary_request(deployment, invocation, retry, None, false)
}

/// The placed scalar checkpoint root: `RetrySafe` without a classified retry
/// permits only re-entry from its committed checkpoint.
pub(super) fn validate_checkpoint_request(
    deployment: &Deployment,
    invocation: &Invocation,
    retry: Option<RetryPolicy>,
) -> Result<()> {
    require(!retry.is_some_and(|policy| policy.is_extended()))?;
    validate_ordinary_request(
        deployment,
        invocation,
        retry,
        None,
        invocation.loss_policy == LossPolicy::RetrySafe,
    )
}

fn validate_ordinary_request(
    deployment: &Deployment,
    invocation: &Invocation,
    retry: Option<RetryPolicy>,
    objects: Option<&RetainedPlan>,
    allow_loss_recovery: bool,
) -> Result<()> {
    let contract_matches = match objects {
        // A linked object target pins the link revision and the source
        // descriptor digest, like a fresh object graph.
        Some(plan) => {
            plan.revision == invocation.id.revision && plan.digest == invocation.output_contract
        }
        None => {
            invocation.output_contract == output_contract()
                || (invocation.output_contract == artifact_output_contract()
                    && !retry.is_some_and(|policy| policy.is_extended()))
        }
    };
    require(
        deployment.namespace == NAMESPACE
            && invocation.is_valid()
            && invocation.id.run == RUN
            && invocation.definition == invocation.id.revision
            && contract_matches
            && (invocation.loss_policy == LossPolicy::Hold
                || (allow_loss_recovery
                    && invocation.output_contract == output_contract()
                    && retry.is_none()))
            && retry.is_none_or(|policy| policy.is_valid()),
    )
}

pub(super) fn ordinary_route(tx: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT ((scope_count = 0 AND once_only = 0)
                    OR (once_only = 1 AND scope_count > 0 AND run = 'local-preview-v1'))
                AND gated_dispatch = 0
                AND required_outputs IS NULL AND capture_contract IS NULL
                AND consumption_contract IS NULL AND protected_binding IS NULL
                AND protected_consumption IS NULL AND gated_recipe IS NULL AND combined_plan IS NULL
         FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

pub(super) fn has_extended_retry(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE retry_max > 1 OR retry_exponential = 1)",
        [],
        |r| r.get(0),
    )?)
}

pub(super) fn unconfigured_route(tx: &Connection) -> Result<bool> {
    let placed: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM placement_policy) OR EXISTS (SELECT 1 FROM preview_placement)",
        [],
        |r| r.get(0),
    )?;
    Ok(!placed && super::preview_rerun_target::read_link(tx)?.is_none())
}

pub(super) fn supports_extended_retry(
    tx: &Connection,
    objects: Option<&RetainedPlan>,
) -> Result<bool> {
    if objects.is_some_and(RetainedPlan::supports_placement)
        && super::preview_placement::mode(tx)?.is_some()
    {
        return Ok(true);
    }
    // A linked object target is unconfigured and keeps the bounded budget of
    // its source object plan; a linked scalar target keeps one fixed retry.
    if objects.is_some_and(|plan| plan.linked) {
        return Ok(super::preview_placement::mode(tx)?.is_none());
    }
    unconfigured_route(tx)
}

pub(super) fn validate_history(
    conn: &Connection,
    namespace: &str,
    objects: Option<&RetainedPlan>,
) -> Result<()> {
    validate_projected_history(conn, namespace, objects, None)
}

/// An extra epoch is legal only for the exact invocation whose deferred
/// writer and contiguous closed prefix have already been independently read.
pub(super) fn validate_projected_history(
    conn: &Connection,
    namespace: &str,
    objects: Option<&RetainedPlan>,
    deferred: Option<&InvocationId>,
) -> Result<()> {
    let binding = params![
        deferred.map(|id| id.run.as_str()),
        deferred.map(|id| id.revision.as_str()),
        deferred.map(|id| id.task.as_str()),
    ];
    let invalid: bool = conn.query_row(
        "WITH invocation_projection AS (
              SELECT i.*, (i.run IS ?1 AND i.revision IS ?2 AND i.task IS ?3) AS deferred
              FROM invocation i
         ) SELECT EXISTS (
             SELECT 1 FROM attempt a JOIN invocation_projection i USING (run, revision, task)
             LEFT JOIN preview_retry_failure f USING (run, revision, task, epoch)
             WHERE (a.state = 'retry_failed') != (f.epoch IS NOT NULL)
               OR (f.epoch IS NOT NULL AND (
                   i.retry_delay_ms IS NULL OR a.deadline <= f.failed_at_ms
                   OR a.dispatch_gate IS NOT NULL
                   OR (a.placement_revision IS NOT NULL) != (i.placement IS NOT NULL)
                   OR (i.placement IS NOT NULL AND NOT EXISTS (SELECT 1 FROM preview_placement))
                   OR (i.deferred AND NOT EXISTS (
                     SELECT 1 FROM attempt first JOIN worker w ON w.incarnation = a.worker
                     WHERE (first.run,first.revision,first.task,first.epoch) =
                           (a.run,a.revision,a.task,1)
                       AND first.deployment = a.deployment AND w.deployment = a.deployment))
                   OR EXISTS (SELECT 1 FROM accepted c WHERE
                       (c.run, c.revision, c.task, c.epoch) = (a.run, a.revision, a.task, a.epoch))
                   OR f.epoch > i.retry_max + i.deferred
                   OR (f.epoch = i.epoch AND i.state NOT IN ('ready', 'cancel_held')
                       AND NOT (i.deferred AND i.state = 'cancelled'))))
             UNION ALL SELECT 1 FROM invocation_projection i LEFT JOIN attempt a USING (run, revision, task, epoch)
             WHERE i.retry_delay_ms IS NOT NULL AND (
                 (SELECT count(*) FROM preview_retry_failure p
                  WHERE (p.run, p.revision, p.task) = (i.run, i.revision, i.task) AND p.epoch < i.epoch)
                    != max(i.epoch - 1 - i.deferred, 0)
                 OR (i.epoch > 0 AND NOT coalesce(
                     CASE i.state
                         WHEN 'ready' THEN a.state = CASE WHEN i.deferred AND i.epoch = 1
                             THEN 'deferred' ELSE 'retry_failed' END
                         WHEN 'cancelled' THEN i.deferred AND a.state IN ('deferred', 'retry_failed')
                         WHEN 'claimed' THEN a.state = 'dispatch'
                         WHEN 'accepted' THEN a.state = 'accepted'
                         WHEN 'held' THEN a.state = 'held'
                         WHEN 'cancel_held' THEN a.state IN ('held', 'retry_failed')
                         ELSE 0 END, 0))
                 OR (i.retry_max > 1 OR i.retry_exponential = 1) AND (
                     EXISTS (SELECT 1 FROM preview_all_done j
                             WHERE (j.run, j.revision, j.task) = (i.run, i.revision, i.task))
                     OR EXISTS (SELECT 1 FROM attempt p WHERE
                         (p.run, p.revision, p.task) = (i.run, i.revision, i.task)
                         AND (p.dispatch_gate IS NOT NULL
                              OR (p.placement_revision IS NOT NULL) != (i.placement IS NOT NULL))))
             )
         )",
        binding,
        |r| r.get(0),
    )?;
    if invalid {
        return Err(CommandError::Format);
    }
    if has_extended_retry(conn)? && !supports_extended_retry(conn, objects)? {
        return Err(CommandError::Format);
    }
    let mut stmt = conn.prepare(
        "SELECT i.run, i.revision, i.task, i.definition, i.inputs, i.output_contract,
                i.retry_delay_ms, i.retry_max, i.retry_exponential, i.predecessors,
                f.epoch, f.failed_at_ms, f.eligible_at_ms, a.id, a.worker, a.deployment
         FROM invocation i LEFT JOIN preview_retry_failure f USING (run, revision, task)
         LEFT JOIN attempt a ON (a.run, a.revision, a.task, a.epoch) = (f.run, f.revision, f.task, f.epoch)
         WHERE i.retry_delay_ms IS NOT NULL",
    )?;
    let mut rows = stmt.query([])?;
    let deployment = Deployment {
        namespace: namespace.to_owned(),
        incarnation: String::new(),
    };
    while let Some(row) = rows.next()? {
        let invocation = Invocation {
            id: read_id(row)?,
            definition: row.get(3)?,
            inputs: row.get(4)?,
            output_contract: row.get(5)?,
            loss_policy: LossPolicy::Hold,
        };
        let policy = read_retry_policy(row, 6)?.ok_or(CommandError::Format)?;
        validate_ordinary_request(&deployment, &invocation, Some(policy), objects, false)
            .map_err(|_| CommandError::Format)?;
        let predecessors: Vec<String> =
            serde_json::from_str(row.get_ref(9)?.as_str().map_err(|_| CommandError::Format)?)
                .map_err(|_| CommandError::Format)?;
        if canonical_predecessors(&invocation.id, &predecessors).as_deref() != Some(&predecessors) {
            return Err(CommandError::Format);
        }
        if let Some(epoch) = row.get::<_, Option<i64>>(10)? {
            let fence = Fence {
                invocation: invocation.id,
                epoch,
                attempt: row.get(13)?,
                worker_incarnation: row.get(14)?,
                deployment: Deployment {
                    namespace: namespace.to_owned(),
                    incarnation: row.get(15)?,
                },
            };
            let ordinal = epoch - i64::from(deferred == Some(&fence.invocation));
            if !valid_fence(&fence)
                || policy.eligible_for_retry(row.get(11)?, ordinal) != Some(row.get(12)?)
            {
                return Err(CommandError::Format);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
