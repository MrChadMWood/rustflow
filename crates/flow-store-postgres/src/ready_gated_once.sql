-- Cut the page before checking predecessors and named replacements.
WITH candidates AS MATERIALIZED (
    SELECT run, revision, task, predecessors FROM flow_native_v1.invocation
    WHERE state = 'ready' AND once_only AND gated_dispatch AND (run, revision, task) > ($1, $2, $3)
    ORDER BY run, revision, task LIMIT $4
)
SELECT i.run, i.revision, i.task,
    NOT EXISTS (
        SELECT 1 FROM pg_catalog.unnest(i.predecessors) p(task)
        WHERE NOT EXISTS (
            SELECT 1 FROM flow_native_v1.acceptance a
            WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.task) AND a.succeeded
        )
    ) AND NOT EXISTS (
        SELECT 1 FROM flow_native_v1.once_recovery o
        WHERE (o.run, o.revision, o.task) = (i.run, i.revision, i.task)
    ) AS eligible, NULL::text[] AS control_parents
FROM candidates i ORDER BY i.run, i.revision, i.task
