-- First-admission candidates for declared once-only local-preview tasks. The
-- claim still checks once guards and every overlapping write reservation.
SELECT i.run, i.revision, i.task,
 NOT EXISTS (
    SELECT 1 FROM pg_catalog.unnest(i.predecessors) p(task)
    WHERE NOT COALESCE((
        SELECT a.succeeded FROM flow_native_v1.acceptance a
        WHERE (a.run, a.revision, a.task) = (i.run, i.revision, p.task)
    ), false)
 ) AS eligible,
 NULL::text[] AS control_parents
FROM flow_native_v1.invocation i
WHERE i.run = 'local-preview-v1' AND i.once_only AND NOT i.gated_dispatch
  AND i.state = 'ready' AND i.epoch = 0
  AND (i.run, i.revision, i.task) > ($1, $2, $3)
ORDER BY i.run, i.revision, i.task LIMIT $4
