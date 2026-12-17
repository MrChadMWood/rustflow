-- Bound queued candidates before checking their predecessor evidence.
WITH candidates AS MATERIALIZED (
    SELECT i.run, i.revision, i.task, i.predecessors, i.state, i.epoch, i.ordinary_retry_delay_ms,
           i.ordinary_retry_exponential, i.deadline_at_ms
    FROM flow_native_v1.invocation i
    WHERE i.state IN ('ready', 'retry_waiting') AND i.protected_binding IS NULL AND NOT i.once_only
      AND i.run <> 'local-materialization-v1'
      AND NOT EXISTS (SELECT 1 FROM flow_native_v1.ordinary_deferral d WHERE (d.run,d.revision,d.task)=(i.run,i.revision,i.task))
      AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt a WHERE (a.run,a.revision,a.task)=(i.run,i.revision,i.task) AND a.state='deferred')
      AND (i.run, i.revision, i.task) > ($1, $2, $3)
    ORDER BY i.run, i.revision, i.task LIMIT $4
)
SELECT i.run, i.revision, i.task,
 (i.state = 'ready' OR EXISTS (
    SELECT 1 FROM flow_native_v1.attempt a
    WHERE (a.run, a.revision, a.task, a.epoch) = (i.run, i.revision, i.task, i.epoch)
      AND a.state = 'retry_scheduled'
      AND a.retry_eligible_ms - CASE WHEN i.ordinary_retry_exponential THEN least(i.ordinary_retry_delay_ms::bigint << (a.epoch - 1)::integer, 60000) ELSE i.ordinary_retry_delay_ms END = a.retry_recorded_ms
      AND a.retry_eligible_ms <= floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint
 )) AND (i.deadline_at_ms IS NULL OR (
    i.deadline_at_ms > floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint
    AND (EXISTS (SELECT 1 FROM flow_native_v1.preview_object_plan p WHERE p.revision = i.revision)
         OR (to_regclass('flow_native_v1.local_preview_v1') IS NOT NULL
             AND to_regclass('flow_native_v1.preview_rerun_link') IS NULL
             AND NOT EXISTS (SELECT 1 FROM flow_native_v1.preview_object_plan)
             AND EXISTS (SELECT 1 FROM flow_native_v1.placement_head
                         WHERE singleton AND revision IS NULL AND NOT installed_preview)))
 )) AND (j.task IS NOT NULL OR NOT EXISTS (
    SELECT 1 FROM pg_catalog.unnest(i.predecessors) p(task)
    WHERE NOT COALESCE((
        SELECT a.succeeded FROM flow_native_v1.acceptance a
        WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.task)
    ), false)
)) AS eligible,
 CASE WHEN j.task IS NOT NULL THEN i.predecessors END AS control_parents
FROM candidates i
LEFT JOIN flow_native_v1.preview_all_done j USING (run, revision, task)
ORDER BY i.run, i.revision, i.task
