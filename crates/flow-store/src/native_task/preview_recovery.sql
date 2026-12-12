-- Additional restrictions on the ordinary preview projection, not restrictions
-- on the generic native restore API.
SELECT EXISTS (
    SELECT 1 FROM invocation i WHERE
        i.predecessors != (
            SELECT json_group_array(value ORDER BY key) FROM json_each(i.predecessors))
        OR i.required_outputs IS NOT NULL OR i.capture_contract IS NOT NULL
        OR i.consumption_contract IS NOT NULL OR i.protected_binding IS NOT NULL
        OR i.protected_consumption IS NOT NULL OR i.gated_recipe IS NOT NULL
        OR i.once_only != 0 OR i.combined_plan IS NOT NULL
        OR (i.epoch > 0 AND NOT EXISTS (SELECT 1 FROM preview_all_done j
                WHERE (j.run, j.revision, j.task) = (i.run, i.revision, i.task)) AND EXISTS (
            SELECT 1 FROM json_each(i.predecessors) p WHERE NOT EXISTS (
                SELECT 1 FROM accepted a WHERE (a.run, a.revision, a.task) =
                    (i.run, i.revision, p.value) AND a.succeeded = 1)))
    UNION ALL SELECT 1 FROM attempt a JOIN invocation i USING (run, revision, task)
        WHERE a.dispatch_gate IS NOT NULL OR (a.placement_revision IS NOT NULL) != ?1
           OR (a.epoch < i.epoch AND a.state != CASE
                    WHEN ?2 AND a.epoch = 1 AND a.state = 'deferred' THEN 'deferred'
                    WHEN i.retry_safe = 1 THEN 'expired' ELSE 'retry_failed' END)
           OR (a.state = 'dispatch' AND a.deployment != (SELECT incarnation FROM deployment))
           OR EXISTS (SELECT 1 FROM attempt prior
               JOIN deployment_history h ON h.incarnation = prior.deployment
               JOIN deployment_history later ON later.incarnation = a.deployment
               WHERE (prior.run, prior.revision, prior.task) = (a.run, a.revision, a.task)
                 AND prior.epoch < a.epoch AND h.sequence > later.sequence)
    UNION ALL SELECT 1 FROM accepted WHERE
        captured != 0 OR consumption IS NOT NULL OR reconciled != 0
        OR succeeded != bundled OR (length(bundle) > 512 AND NOT (?3 AND named_bundle = 1))
    UNION ALL SELECT 1 WHERE NOT EXISTS (
        SELECT 1 FROM main.sqlite_schema WHERE name = 'preview_rerun_link' AND type = 'table')
    UNION ALL SELECT 1 FROM deployment_history WHERE generation_floor != 0
    UNION ALL SELECT 1 WHERE (SELECT highwater FROM write_generation WHERE singleton = 1) IS NOT 0
    UNION ALL SELECT 1 FROM declared_write
    UNION ALL SELECT 1 FROM write_reservation
    UNION ALL SELECT 1 FROM protected_key
    UNION ALL SELECT 1 FROM once_guard
    UNION ALL SELECT 1 FROM source_capture
    UNION ALL SELECT 1 FROM consumed_input
    UNION ALL SELECT 1 FROM trigger_evaluation
    UNION ALL SELECT 1 FROM trigger_request_intent
    UNION ALL SELECT 1 FROM catalog_task_cut
)
