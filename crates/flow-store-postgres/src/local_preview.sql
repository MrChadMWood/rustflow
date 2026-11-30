SELECT i.run, i.revision, i.task, i.inputs, i.predecessors, i.epoch,
       i.state AS invocation_state, t.id AS attempt_id, t.state AS attempt_state,
       t.worker, t.deadline_ms, a.commit_id, a.succeeded, a.outcome,
       CASE WHEN octet_length(a.bundle) <= 512 THEN a.bundle END AS bundle,
       (i.definition = i.revision AND i.output_contract = $1
        AND NOT i.retry_safe AND i.scope_count = 0 AND i.placement IS NULL
        AND i.protected_binding IS NULL AND i.required_outputs IS NULL
        AND i.capture_contract IS NULL AND i.consumption_contract IS NULL
        AND i.protected_consumption IS NULL AND NOT i.gated_dispatch AND NOT i.once_only
        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.declared_write d
                        WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task))
        AND (t.id IS NULL OR (t.epoch = i.epoch AND w.deployment IS NOT DISTINCT FROM $3::text
             AND t.placement_revision IS NULL AND t.dispatch_gate IS NULL
             AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation r
                             WHERE (r.run, r.revision, r.task, r.epoch) = (t.run, t.revision, t.task, t.epoch))
             AND NOT EXISTS (SELECT 1 FROM flow_native_v1.protected_key k
                             WHERE (k.run, k.revision, k.task, k.epoch) = (t.run, t.revision, t.task, t.epoch))
             AND NOT EXISTS (SELECT 1 FROM flow_native_v1.once_guard g WHERE g.attempt = t.id)))
       ) AS ordinary,
       (a.attempt = t.id AND NOT a.captured AND NOT a.reconciled AND a.consumption IS NULL
        AND a.bundled = a.succeeded AND a.bundled = (a.bundle IS NOT NULL)) AS ordinary_acceptance
FROM flow_native_v1.invocation i
-- Join all attempts, not just the current epoch: any other retained attempt
-- makes this single-attempt preview history invalid.
LEFT JOIN flow_native_v1.attempt t
    ON (t.run, t.revision, t.task) = (i.run, i.revision, i.task)
LEFT JOIN flow_native_v1.worker w ON w.incarnation = t.worker
LEFT JOIN flow_native_v1.acceptance a
    ON (a.run, a.revision, a.task) = (i.run, i.revision, i.task)
ORDER BY i.run, i.revision, i.task LIMIT $2
