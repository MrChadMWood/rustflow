//! Passive restore validation for bounded strict sensor histories.
use super::*;
use flow_model::protected_admission::WriteScope;
use std::collections::{BTreeMap, BTreeSet};

struct Progress {
    trigger: String,
    revision: i64,
    cut: i64,
    last: Pin,
    writes: WriteSet,
}

pub(in crate::native_task) fn validate_passive_history(
    conn: &Connection,
    deployment: &Deployment,
    checked: Option<&PreviewLocalTextCheckBinding>,
    binding_second_scope: bool,
) -> Result<Option<InvocationId>> {
    // The other invocations are approved scheduled captures, checked by
    // preview recovery and schedule history. Refuse orphaned or unrelated
    // trigger rows as well as every unsettled or differently routed writer.
    let evaluator = checked.map(|binding| &binding.evaluation.id);
    let triggered_invocations: i64 = conn.query_row(
        "SELECT count(*) FROM invocation WHERE ?1 IS NULL
           OR (run,revision,task) <> (?1,?2,?3)",
        params![
            evaluator.map(|id| &id.run),
            evaluator.map(|id| &id.revision),
            evaluator.map(|id| &id.task)
        ],
        |r| r.get(0),
    )?;
    let scope_count: i64 =
        conn.query_row("SELECT count(*) FROM ordered_capture_scope", [], |row| {
            row.get(0)
        })?;
    require((1..=2).contains(&scope_count))?;
    let expected_progress = if binding_second_scope {
        require(scope_count == 1 && checked.is_some())?;
        0
    } else {
        scope_count
    };
    require(conn.query_row(
        "SELECT ?2 = (SELECT count(*) FROM trigger_logical_run)
            AND ?2 = (SELECT count(*) FROM trigger_evaluation)
            AND ?2 = (SELECT count(*) FROM trigger_evaluation_request)
            AND ?2 = (SELECT count(*) FROM trigger_request_intent)
            AND NOT EXISTS (SELECT 1 FROM attempt WHERE deployment != ?1)
            AND NOT EXISTS (SELECT 1 FROM retention_gap)
            AND NOT EXISTS (SELECT 1 FROM daily_schedule_registration
                WHERE substr(trigger_key, 1, length(?3)) = ?3)
            AND NOT EXISTS (SELECT 1 FROM catalog_task_cut c WHERE NOT EXISTS (
                SELECT 1 FROM daily_schedule_registration s WHERE s.target_digest = c.digest))",
        params![
            deployment.incarnation,
            triggered_invocations,
            SENSOR_TRIGGER_PREFIX
        ],
        |r| r.get::<_, bool>(0),
    )?)?;
    let namespace = &deployment.namespace;
    let mut evaluations = conn.prepare(
        "SELECT e.trigger_key, e.evaluation_id, e.revision, i.run, i.revision, i.task,
                a.commit_id IS NULL
         FROM trigger_evaluation e
         JOIN trigger_evaluation_request q USING (trigger_key, evaluation_id)
         JOIN trigger_logical_run r USING (trigger_key, request_key)
         JOIN invocation i ON i.run = r.run_id
         LEFT JOIN accepted a ON (a.run, a.revision, a.task) = (i.run, i.revision, i.task)
         WHERE substr(e.trigger_key, 1, length(?1)) = ?1 AND i.gated_dispatch = 1
           AND i.gated_recipe IS NOT NULL AND i.scope_count = 1 AND i.predecessors = '[]'
           AND i.placement IS NULL AND i.deadline_at_ms IS NULL
           AND i.combined_plan IS NULL AND i.once_only = 0
           AND q.ordinal = 0 AND i.epoch = 1
           AND ((a.consumption IS NOT NULL AND a.succeeded = 1 AND a.bundled = 0 AND a.epoch = 1)
             OR (a.commit_id IS NULL AND i.state IN ('held', 'cancel_held')) )
         ORDER BY e.trigger_key, e.revision",
    )?;
    let mut rows = evaluations.query([SENSOR_TRIGGER_PREFIX])?;
    let mut admitted = BTreeSet::new();
    let mut progress: BTreeMap<String, Progress> = BTreeMap::new();
    let mut held: Option<(String, InvocationId)> = None;
    while let Some(row) = rows.next()? {
        let trigger: String = row.get(0)?;
        let evaluation_id: String = row.get(1)?;
        let revision: i64 = row.get(2)?;
        require((1..=capture_order::MAX_ORIGIN_CUT).contains(&revision))?;
        let id = InvocationId {
            run: row.get(3)?,
            revision: row.get(4)?,
            task: row.get(5)?,
        };
        require(admitted.insert(id.clone()))?;
        let retained =
            read_evaluation(conn, &trigger, &evaluation_id)?.ok_or(CommandError::Format)?;
        let cursor: Cursor =
            serde_json::from_slice(&retained.next_cursor).map_err(|_| CommandError::Format)?;
        require(cursor.cut <= checkpoint::read_checkpoint(conn, &cursor.source)?.revision)?;
        let raw = consumption::read_gated_recipe(conn, &id)?.ok_or(CommandError::Format)?;
        let recipe = Recipe::parse(&raw)?;
        require(recipe.after_empty.is_none())?;
        let exact =
            ExactCaptureRequest::parse_retained(&recipe.exact).map_err(|_| CommandError::Format)?;
        let (intent, _) =
            consumption::read_intent_pins(conn, &id, namespace)?.ok_or(CommandError::Format)?;
        let scope = intent.scope();
        let scope_digest = scope.digest();
        require(
            held.as_ref()
                .is_none_or(|(scope, _)| scope != &scope_digest),
        )?;
        let prior = progress.get(&scope_digest);
        // An unseen scope must own revision 1, which is unique per trigger.
        // Successors must retain that trigger and the scope's own frontier.
        let expected_revision = prior.map_or(0, |record| record.revision);
        require(revision == expected_revision + 1)?;
        let active = binding(conn, scope)?.ok_or(CommandError::Format)?;
        // Recover the policy from the validated scope and accepted evaluator,
        // never from the recipe or a replacement sidecar. Recheck the exact
        // PASS against the original selection, not today's pending frontier.
        let required = scope_pass(conn, scope, checked)?;
        require(matches_recipe_pass(
            conn,
            deployment,
            &intent,
            &recipe,
            required.as_ref(),
        )?)?;
        let writes = hold::read_writes(conn, &id, namespace, 1)?;
        require(matches!(writes.scopes(), [WriteScope::Resource(_)]))?;
        let (boundary, first) = match (prior, &recipe.edge) {
            (None, None) => (OrderedCaptureBoundary::Initial, active.initial.borrowed()),
            (Some(record), Some((previous, first)))
                if record.trigger == trigger
                    && record.cut <= cursor.cut
                    && previous.borrowed() == record.last.borrowed()
                    && record.writes == writes =>
            {
                (
                    OrderedCaptureBoundary::After(capture_order::CaptureOrderSuffix {
                        prior: previous.borrowed(),
                        first: first.borrowed(),
                    }),
                    first.borrowed(),
                )
            }
            _ => return Err(Rejection::Conflict.into()),
        };
        let invocation = read_invocation(conn, &id)?
            .ok_or(CommandError::Format)?
            .invocation;
        let prepared = prepare(
            conn,
            namespace,
            OrderedCaptureLoad {
                id: &id,
                definition: &invocation.definition,
                scope,
                exact: &exact,
                boundary,
                writes: &writes,
            },
            required.as_ref().map(|(digest, _)| digest.clone()),
        )?;
        require(prepared.raw == raw && check(conn, namespace, &active, &intent, &exact, &recipe)?)?;
        let evaluation = Evaluation::new(
            deployment,
            &OrderedCaptureWake {
                trigger: &trigger,
                expected_revision,
                source_cut: cursor.cut,
                daily: None,
                required_pass: required.as_ref().map(|(_, pass)| pass),
            },
            &exact,
            &prepared,
        )?;
        require(
            evaluation.record == retained
                && matches!(
                    evaluation.resolve(conn, namespace, &prepared)?,
                    Some(OrderedSensorDecision::Admit(_, None))
                ),
        )?;
        if row.get::<_, bool>(6)? {
            require(scope_count == 2 && checked.is_none() && held.is_none())?;
            validate_dispatched_hold(conn, deployment, &prepared, &writes)?;
            held = Some((scope_digest.clone(), id));
        }
        progress.insert(
            scope_digest,
            Progress {
                trigger,
                revision,
                cut: cursor.cut,
                last: first.into(),
                writes,
            },
        );
    }
    // Each proved evaluation has one ordinal-zero request, one delivered run,
    // and one distinct confirmation or the one proved hold. Exhaust the sensor
    // partition independently so an orphan row cannot balance another
    // trigger's missing row. Passive recovery requires native progress in
    // every scope; provisioning requires the sole existing scope be unstarted.
    require(
        progress.len() as i64 == expected_progress
            && conn.query_row(
                "SELECT ?2 - ?3 = (SELECT count(*) FROM accepted WHERE consumption IS NOT NULL)
                AND ?2 = (SELECT count(*) FROM invocation WHERE gated_recipe IS NOT NULL)
                AND ?2 = (SELECT count(*) FROM trigger_evaluation
                    WHERE substr(trigger_key, 1, length(?1)) = ?1)
                AND ?2 = (SELECT count(*) FROM trigger_evaluation_request
                    WHERE substr(trigger_key, 1, length(?1)) = ?1)
                AND ?2 = (SELECT count(*) FROM trigger_request_intent
                    WHERE substr(trigger_key, 1, length(?1)) = ?1)
                AND ?2 = (SELECT count(*) FROM trigger_logical_run
                    WHERE substr(trigger_key, 1, length(?1)) = ?1)",
                params![
                    SENSOR_TRIGGER_PREFIX,
                    admitted.len() as i64,
                    i64::from(held.is_some())
                ],
                |row| row.get::<_, bool>(0),
            )?,
    )?;
    Ok(held.map(|(_, id)| id))
}

fn validate_dispatched_hold(
    conn: &Connection,
    deployment: &Deployment,
    prepared: &OrderedSubmission,
    writes: &WriteSet,
) -> Result<()> {
    let id = &prepared.invocation.id;
    // Native held inspection proves an unreleased reservation, held attempt,
    // authorized dispatch gate, and the original pinned protected intent.
    let held =
        consumption::read_held(conn, id, &deployment.namespace)?.ok_or(Rejection::Conflict)?;
    let hold = &held.hold.summary;
    let [input] = held.intent.inputs() else {
        return Err(CommandError::Format);
    };
    require(
        held.intent == prepared.intent
            && hold.invocation == *id
            && hold.epoch == 1
            && &held.hold.writes == writes
            && consumption::lookup_input(conn, &held.intent.scope_digest(), input)?.is_none(),
    )?;
    let worker: String = conn.query_row(
        "SELECT a.worker FROM attempt a JOIN worker w ON w.incarnation = a.worker AND w.deployment = a.deployment
         WHERE a.id = ?1 AND (a.run, a.revision, a.task) = (?2, ?3, ?4)
           AND a.epoch = ?5 AND a.deployment = ?6 AND a.state = 'held'
           AND a.deadline > 0 AND a.placement_revision IS NULL",
        params![hold.attempt, id.run, id.revision, id.task, hold.epoch, deployment.incarnation],
        |row| row.get(0),
    )?;
    require(valid_fence(&Fence {
        deployment: deployment.clone(),
        invocation: id.clone(),
        worker_incarnation: worker,
        attempt: hold.attempt.clone(),
        epoch: hold.epoch,
    }))
}
