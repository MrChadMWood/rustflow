-- One invocation, its exact current epoch, and its unique acceptance and
-- reservation. The release parity below is the point form of the native
-- write-reservation history predicate; it does not decode any resolution.
SELECT i.run, i.revision, i.task, t.worker, t.id, i.epoch,
       w.deployment, a.commit_id, a.succeeded, a.outcome,
       i.state AS invocation_state, i.retry_safe, i.scope_count,
       t.state AS attempt_state, a.attempt AS accepted_attempt,
       r.generation, r.epoch AS reservation_epoch, r.released,
       num_nonnulls(CASE WHEN a.succeeded THEN true END, x.hold_generation,
                    u.original_attempt, du.attempt, ou.hold_generation) AS resolutions
FROM flow_native_v1.invocation i
LEFT JOIN flow_native_v1.attempt t USING (run, revision, task, epoch)
LEFT JOIN flow_native_v1.worker w ON w.incarnation = t.worker
LEFT JOIN flow_native_v1.acceptance a ON (a.run, a.revision, a.task) = (i.run, i.revision, i.task)
LEFT JOIN flow_native_v1.write_reservation r ON (r.run, r.revision, r.task) = (i.run, i.revision, i.task)
LEFT JOIN flow_native_v1.write_exclusion_release x ON x.hold_generation = r.generation
LEFT JOIN flow_native_v1.dispatch_gate_seal s ON s.hold_generation = r.generation
LEFT JOIN flow_native_v1.non_start_use u ON u.original_attempt = s.attempt
LEFT JOIN flow_native_v1.deliberate_repeat d ON d.hold_generation = r.generation
LEFT JOIN flow_native_v1.deliberate_repeat_use du ON du.attempt = d.attempt
LEFT JOIN flow_native_v1.once_recovery_use ou ON ou.hold_generation = r.generation
WHERE (i.run, i.revision, i.task) = ($1, $2, $3)
