-- The current, unreleased hold of one invocation and its declared scopes.
-- History-only relations (once reconciliation) are read only by
-- inspect_hold_history.sql, so a catalog reader needs no grant on them.
SELECT r.run, r.revision, r.task, r.generation, r.epoch, t.id AS attempt, i.state,
       a.commit_id AS failed_commit, i.scope_count, d.kind, d.name, d.slice,
       NULL::text AS adopted_reason
FROM flow_native_v1.write_reservation r
JOIN flow_native_v1.invocation i USING (run, revision, task, epoch)
JOIN flow_native_v1.attempt t USING (run, revision, task, epoch)
LEFT JOIN flow_native_v1.acceptance a ON (a.run, a.revision, a.task, a.attempt) =
                                        (t.run, t.revision, t.task, t.id) AND NOT a.succeeded
LEFT JOIN LATERAL (
    SELECT kind, name, slice FROM flow_native_v1.declared_write d
    WHERE (d.run, d.revision, d.task) = (r.run, r.revision, r.task)
    ORDER BY kind, name, slice LIMIT $4
) d ON true
WHERE (r.run, r.revision, r.task) = ($1, $2, $3) AND NOT r.released
  AND i.state IN ('held', 'cancel_held', 'complete')
