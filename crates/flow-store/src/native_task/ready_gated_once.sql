WITH candidates AS MATERIALIZED (
    SELECT run, revision, task, predecessors FROM invocation INDEXED BY invocation_gated_once_ready
    WHERE state = 'ready' AND once_only = 1 AND gated_dispatch = 1
        AND (run, revision, task) > (?1, ?2, ?3)
    ORDER BY run, revision, task LIMIT ?4
)
SELECT i.run, i.revision, i.task,
    NOT EXISTS (
        SELECT 1 FROM json_each(i.predecessors) p
        WHERE NOT EXISTS (
            SELECT 1 FROM accepted a
            WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.value) AND a.succeeded = 1
        )
    ) AND NOT EXISTS (
        SELECT 1 FROM once_recovery o
        WHERE (o.run, o.revision, o.task) = (i.run, i.revision, i.task)
    ), NULL
FROM candidates i ORDER BY i.run, i.revision, i.task
