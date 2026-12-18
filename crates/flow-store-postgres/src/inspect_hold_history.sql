-- A current or released hold of one invocation, for history. The current
-- form is inspect_hold.sql.
SELECT r.run, r.revision, r.task, r.generation, r.epoch, t.id AS attempt, i.state,
       a.commit_id AS failed_commit, i.scope_count, d.kind, d.name, d.slice,
       o.hold_reason AS adopted_reason
FROM flow_native_v1.write_reservation r
JOIN flow_native_v1.invocation i USING (run, revision, task, epoch)
JOIN flow_native_v1.attempt t USING (run, revision, task, epoch)
LEFT JOIN flow_native_v1.acceptance a ON (a.run, a.revision, a.task, a.attempt) =
                                        (t.run, t.revision, t.task, t.id) AND NOT a.succeeded
-- History only: an ordinary once original that adopted its deliberate
-- replacement's accepted result keeps its hold for once-recovery history.
LEFT JOIN flow_native_v1.once_reconciliation o
    ON o.hold_generation = r.generation AND o.replacement_commit IS NOT NULL
   AND i.state = 'complete' AND r.released
   AND EXISTS (SELECT 1 FROM flow_native_v1.acceptance s
               WHERE s.commit_id = o.commit_id AND s.attempt = t.id AND s.succeeded)
LEFT JOIN LATERAL (
    SELECT kind, name, slice FROM flow_native_v1.declared_write d
    WHERE (d.run, d.revision, d.task) = (r.run, r.revision, r.task)
    ORDER BY kind, name, slice LIMIT $4
) d ON true
WHERE (r.run, r.revision, r.task) = ($1, $2, $3)
  AND (i.state IN ('held', 'cancel_held') OR (i.state = 'complete' AND (NOT r.released OR a.commit_id IS NOT NULL))
       OR o.hold_generation IS NOT NULL)
