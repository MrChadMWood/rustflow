WITH candidates AS MATERIALIZED (
    SELECT run, revision, task, predecessors FROM invocation INDEXED BY invocation_ready
    WHERE state = 'ready' AND protected_binding IS NULL AND once_only = 0 AND (run, revision, task) > (?1, ?2, ?3)
    ORDER BY run, revision, task LIMIT ?4
)
SELECT i.run, i.revision, i.task, NOT EXISTS (
    SELECT 1 FROM json_each(i.predecessors) p
    WHERE NOT EXISTS (
        SELECT 1 FROM accepted a
        WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.value) AND a.succeeded = 1
    )
)
FROM candidates i ORDER BY i.run, i.revision, i.task
