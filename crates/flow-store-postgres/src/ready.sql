-- Bound queued candidates before checking their predecessor evidence.
WITH candidates AS MATERIALIZED (
    SELECT run, revision, task, predecessors FROM flow_native_v1.invocation
    WHERE state = 'ready' AND protected_binding IS NULL AND NOT once_only AND (run, revision, task) > ($1, $2, $3)
    ORDER BY run, revision, task LIMIT $4
)
SELECT i.run, i.revision, i.task, NOT EXISTS (
    SELECT 1 FROM pg_catalog.unnest(i.predecessors) p(task)
    WHERE NOT COALESCE((
        SELECT a.succeeded FROM flow_native_v1.acceptance a
        WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.task)
    ), false)
) AS eligible
FROM candidates i
ORDER BY i.run, i.revision, i.task
