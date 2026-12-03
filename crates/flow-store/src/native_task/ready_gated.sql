WITH candidates AS MATERIALIZED (
    SELECT run, revision, task, predecessors, gated_recipe FROM invocation INDEXED BY invocation_gated_ready
    WHERE state = 'ready' AND gated_recipe IS NOT NULL AND (run, revision, task) > (?1, ?2, ?3)
    ORDER BY run, revision, task LIMIT ?4
)
SELECT i.run, i.revision, i.task,
    json_extract(i.gated_recipe, '$[0]') = 'rustflow/exact-capture-request/v1' AND NOT EXISTS (
        SELECT 1 FROM json_each(i.predecessors) p
        WHERE NOT EXISTS (
            SELECT 1 FROM accepted a
            WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.value) AND a.succeeded = 1
        )
    ) AND NOT EXISTS (
        SELECT 1 FROM non_start_eligibility e
        WHERE (e.run, e.revision, e.task) = (i.run, i.revision, i.task)
    ) AND NOT EXISTS (
        SELECT 1 FROM deliberate_repeat d
        WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task)
    ), NULL
FROM candidates i ORDER BY i.run, i.revision, i.task
