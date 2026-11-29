SELECT i.run, i.revision, i.task FROM flow_native_v1.invocation i
WHERE i.state = 'ready' AND (i.run, i.revision, i.task) > ($1, $2, $3)
AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.unnest(i.predecessors) p(task)
    WHERE NOT EXISTS (
        SELECT 1 FROM flow_native_v1.acceptance a
        WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.task) AND a.succeeded
    )
)
ORDER BY i.run, i.revision, i.task LIMIT $4
