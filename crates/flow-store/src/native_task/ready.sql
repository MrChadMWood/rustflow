SELECT i.run, i.revision, i.task FROM invocation i
WHERE i.state = 'ready' AND (i.run, i.revision, i.task) > (?1, ?2, ?3)
AND NOT EXISTS (
    SELECT 1 FROM json_each(i.predecessors) p
    WHERE NOT EXISTS (
        SELECT 1 FROM accepted a
        WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.value) AND a.succeeded = 1
    )
)
ORDER BY i.run, i.revision, i.task LIMIT ?4
