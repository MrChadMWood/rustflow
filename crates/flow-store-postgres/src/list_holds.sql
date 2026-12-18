-- Bound the reservation window before looking at invocation state. In
-- particular, active entries consume page slots, even if their leases expired.
WITH candidates AS MATERIALIZED (
    SELECT generation, run, revision, task, epoch FROM flow_native_v1.write_reservation
    WHERE NOT released AND generation > $1
    ORDER BY generation LIMIT $2
)
SELECT r.run, r.revision, r.task, r.generation, r.epoch, h.attempt, h.state, h.failed_commit,
       NULL::text AS adopted_reason
FROM candidates r
LEFT JOIN LATERAL (
    SELECT t.id AS attempt, i.state, a.commit_id AS failed_commit
    FROM flow_native_v1.invocation i
    JOIN flow_native_v1.attempt t USING (run, revision, task, epoch)
    LEFT JOIN flow_native_v1.acceptance a ON (a.run, a.revision, a.task, a.attempt) =
                                            (t.run, t.revision, t.task, t.id) AND NOT a.succeeded
    WHERE (i.run, i.revision, i.task, i.epoch) = (r.run, r.revision, r.task, r.epoch)
    LIMIT 1
) h ON true
ORDER BY r.generation
