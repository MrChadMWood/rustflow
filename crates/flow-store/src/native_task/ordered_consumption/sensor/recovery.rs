//! Passive restore validation for up to two settled strict sensor histories.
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

pub(in crate::native_task) fn validate_settled_history(
    conn: &Connection,
    deployment: &Deployment,
    evaluator: Option<&InvocationId>,
) -> Result<()> {
    // The other invocations are approved scheduled captures, checked by
    // preview recovery and schedule history. Refuse orphaned or unrelated
    // trigger rows as well as every unsettled or differently routed writer.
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
    let checked = capture::read_bound_check(conn, deployment)?;
    let mut evaluations = conn.prepare(
        "SELECT e.trigger_key, e.evaluation_id, e.revision, a.run, a.revision, a.task
         FROM trigger_evaluation e
         JOIN trigger_evaluation_request q USING (trigger_key, evaluation_id)
         JOIN trigger_logical_run r USING (trigger_key, request_key)
         JOIN accepted a ON a.run = r.run_id
         JOIN invocation i ON (i.run,i.revision,i.task) = (a.run,a.revision,a.task)
         WHERE substr(e.trigger_key, 1, length(?1)) = ?1 AND i.gated_dispatch = 1
           AND i.gated_recipe IS NOT NULL AND i.scope_count = 1 AND i.predecessors = '[]'
           AND i.placement IS NULL AND i.deadline_at_ms IS NULL
           AND i.combined_plan IS NULL AND i.once_only = 0
           AND a.consumption IS NOT NULL AND a.succeeded = 1 AND a.bundled = 0
           AND a.epoch = 1 AND q.ordinal = 0
         ORDER BY e.trigger_key, e.revision",
    )?;
    let mut rows = evaluations.query([SENSOR_TRIGGER_PREFIX])?;
    let mut confirmed = BTreeSet::new();
    let mut progress: BTreeMap<String, Progress> = BTreeMap::new();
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
        require(confirmed.insert(id.clone()))?;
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
        let prior = progress.get(&scope_digest);
        // An unseen scope must own revision 1, which is unique per trigger.
        // Successors must retain that trigger and the scope's own frontier.
        let expected_revision = prior.map_or(0, |record| record.revision);
        require(revision == expected_revision + 1)?;
        let active = binding(conn, scope)?.ok_or(CommandError::Format)?;
        // Recover the policy from the validated scope and accepted evaluator,
        // never from the recipe or a replacement sidecar. Recheck the exact
        // PASS against the original selection, not today's pending frontier.
        let required = scope_pass(conn, scope, checked.as_ref())?;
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
    // and one distinct confirmation. Exhaust the sensor partition independently
    // of the schedule proof so an orphan row cannot balance another trigger's
    // missing row. Every bound scope must have at least one confirmation.
    require(
        progress.len() as i64 == scope_count
            && conn.query_row(
                "SELECT ?2 = (SELECT count(*) FROM accepted WHERE consumption IS NOT NULL)
                AND ?2 = (SELECT count(*) FROM invocation WHERE gated_recipe IS NOT NULL)
                AND ?2 = (SELECT count(*) FROM trigger_evaluation
                    WHERE substr(trigger_key, 1, length(?1)) = ?1)
                AND ?2 = (SELECT count(*) FROM trigger_evaluation_request
                    WHERE substr(trigger_key, 1, length(?1)) = ?1)
                AND ?2 = (SELECT count(*) FROM trigger_request_intent
                    WHERE substr(trigger_key, 1, length(?1)) = ?1)
                AND ?2 = (SELECT count(*) FROM trigger_logical_run
                    WHERE substr(trigger_key, 1, length(?1)) = ?1)",
                params![SENSOR_TRIGGER_PREFIX, confirmed.len() as i64],
                |row| row.get::<_, bool>(0),
            )?,
    )
}
