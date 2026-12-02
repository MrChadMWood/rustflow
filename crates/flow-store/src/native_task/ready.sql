WITH candidates AS MATERIALIZED (
    SELECT run, revision, task, predecessors, epoch, retry_max FROM invocation INDEXED BY invocation_ready
    WHERE state = 'ready' AND protected_binding IS NULL AND once_only = 0 AND (run, revision, task) > (?1, ?2, ?3)
    ORDER BY run, revision, task LIMIT ?4
)
SELECT i.run, i.revision, i.task, (j.task IS NOT NULL OR NOT EXISTS (
    SELECT 1 FROM json_each(i.predecessors) p
    WHERE NOT EXISTS (
        SELECT 1 FROM accepted a
        WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.value) AND a.succeeded = 1
    )
)) AND (i.retry_max IS NULL OR i.epoch = 0 OR (i.epoch <= i.retry_max AND EXISTS (
    SELECT 1 FROM preview_retry_failure f JOIN attempt a USING (run, revision, task, epoch)
    WHERE (f.run, f.revision, f.task, f.epoch) = (i.run, i.revision, i.task, i.epoch)
      AND a.state = 'retry_failed' AND f.eligible_at_ms <= CAST(unixepoch('subsec') * 1000 AS INTEGER)
))), CASE WHEN j.task IS NOT NULL THEN i.predecessors END
FROM candidates i LEFT JOIN preview_all_done j USING (run, revision, task)
ORDER BY i.run, i.revision, i.task
