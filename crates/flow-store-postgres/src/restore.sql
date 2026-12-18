-- Along with the schema's validated keys and FKs, check the state machine and
-- reverse/implicit references that the incremental commands maintain. This is
-- an offline full-history scan, not a bound on database size or elapsed time.
SELECT NOT EXISTS (
    SELECT 1 FROM flow_native_v1.invocation i
    LEFT JOIN flow_native_v1.attempt a USING (run, revision, task)
    LEFT JOIN flow_native_v1.acceptance c USING (run, revision, task)
    GROUP BY i.run, i.revision, i.task, i.epoch, i.state, i.retry_safe, i.checkpoint_v1, c.attempt
    HAVING count(a.id) <> i.epoch OR coalesce(max(a.epoch), 0) <> i.epoch
       OR (NOT i.retry_safe AND ((i.epoch > 1 AND i.ordinary_retry_delay_ms IS NULL
                AND NOT ($2::boolean AND i.checkpoint_v1)) OR bool_or(a.state = 'expired')))
       OR bool_or(a.epoch < i.epoch AND a.state NOT IN ('expired', 'retry_scheduled')
                AND NOT ($2::boolean AND i.checkpoint_v1 AND a.epoch = 1 AND a.state = 'deferred'))
       OR NOT CASE i.state
           WHEN 'ready' THEN i.epoch = 0 OR (i.retry_safe AND bool_or(a.epoch = i.epoch AND a.state = 'expired'))
           WHEN 'retry_waiting' THEN coalesce(bool_or(a.epoch = i.epoch AND a.state = 'retry_scheduled'), false)
           WHEN 'active' THEN coalesce(bool_or(a.epoch = i.epoch AND a.state = 'active'), false)
           WHEN 'held' THEN coalesce(bool_or(a.epoch = i.epoch AND a.state IN ('held', 'expired', 'retry_scheduled')), false)
           WHEN 'cancel_held' THEN coalesce(bool_or(a.epoch = i.epoch AND a.state IN ('held', 'expired', 'retry_scheduled')), false)
           WHEN 'complete' THEN coalesce(bool_or(a.epoch = i.epoch AND a.state = 'complete' AND a.id = c.attempt), false)
           WHEN 'cancelled' THEN i.epoch = 0
           -- A retained checkpoint whose continuation has not been dispatched.
           WHEN 'deferral_waiting' THEN $2::boolean AND i.checkpoint_v1 AND i.epoch = 1
               AND coalesce(bool_or(a.epoch = 1 AND a.state = 'deferred'), false)
           ELSE false END
       OR (i.state = 'complete') <> (c.attempt IS NOT NULL)
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.attempt a
    JOIN flow_native_v1.worker w ON w.incarnation = a.worker
    WHERE (a.state = 'active' AND w.deployment <> $1)
       OR a.id !~ '^[a-zA-Z0-9_.:-]{1,128}$'
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.deployment_incarnation WHERE id !~ '^[a-zA-Z0-9_.:-]{1,128}$'
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.worker
    WHERE incarnation !~ '^[a-zA-Z0-9_.:-]{1,128}$' OR logical_id COLLATE "C" !~ '^[a-zA-Z0-9_.:-]{1,128}$'
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.acceptance c
    LEFT JOIN flow_native_v1.outcome_outbox o USING (commit_id)
    LEFT JOIN flow_native_v1.source_capture e USING (commit_id)
    JOIN flow_native_v1.invocation i ON (i.run,i.revision,i.task) = (c.run,c.revision,c.task)
    WHERE o.commit_id IS NULL OR c.commit_id !~ '^[a-zA-Z0-9_.:-]{1,128}$'
        OR c.outcome COLLATE "C" !~ '^sha256:[a-f0-9]{64}$'
        OR c.captured <> (e.commit_id IS NOT NULL)
        OR (c.captured AND NOT c.succeeded)
        OR (c.captured AND (e.batch_digest IS NOT NULL) <> c.bundled)
        OR (c.succeeded AND (i.capture_contract IS NOT NULL) <> (e.batch_digest IS NOT NULL))
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.capture_source s
    LEFT JOIN flow_native_v1.source_capture e USING (source)
    GROUP BY s.source HAVING count(e.revision) = 0 OR max(e.revision) <> count(e.revision)
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.invocation i
    WHERE i.run !~ '^[a-zA-Z0-9_.:-]{1,128}$' OR i.revision !~ '^[a-zA-Z0-9_.:-]{1,128}$'
       OR i.task !~ '^[a-zA-Z0-9_.:-]{1,128}$'
       OR i.definition COLLATE "C" !~ '^sha256:[a-f0-9]{64}$'
       OR i.inputs COLLATE "C" !~ '^sha256:[a-f0-9]{64}$'
       OR i.output_contract COLLATE "C" !~ '^sha256:[a-f0-9]{64}$'
       OR (i.run LIKE 'trigger-run-v1:%' AND NOT EXISTS (
           SELECT 1 FROM flow_native_v1.trigger_logical_run r WHERE r.run_id = i.run))
       OR i.predecessors <> ARRAY(SELECT DISTINCT p COLLATE "C" FROM unnest(i.predecessors) p ORDER BY 1)
       OR EXISTS (
           SELECT 1 FROM unnest(i.predecessors) p
           LEFT JOIN flow_native_v1.invocation parent
               ON (parent.run, parent.revision, parent.task) = (i.run, i.revision, p)
           LEFT JOIN flow_native_v1.acceptance c
               ON (c.run, c.revision, c.task) = (parent.run, parent.revision, parent.task)
           WHERE p IS NULL OR p = i.task OR parent.task IS NULL OR (i.epoch > 0 AND c.succeeded IS NOT TRUE))
) AND EXISTS (
    SELECT 1 FROM flow_native_v1.placement_head h
    CROSS JOIN (SELECT max(revision) AS last, count(*) AS n FROM flow_native_v1.placement_policy) p
    WHERE h.singleton AND h.revision IS NOT DISTINCT FROM p.last AND p.n = coalesce(p.last, 0)
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.trigger_head h
    LEFT JOIN flow_native_v1.trigger_evaluation e USING (trigger_key)
    GROUP BY h.trigger_key, h.revision
    HAVING count(e.revision) <> h.revision OR coalesce(max(e.revision), 0) <> h.revision
        OR h.trigger_key !~ '^[a-zA-Z0-9_.:-]{1,128}$'
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.trigger_evaluation WHERE evaluation_id !~ '^[a-zA-Z0-9_.:-]{1,128}$'
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.trigger_evaluation_request
    GROUP BY trigger_key, evaluation_id HAVING max(ordinal) <> count(*)
) AND NOT EXISTS (
    SELECT 1 FROM flow_native_v1.trigger_request_intent i
    WHERE NOT EXISTS (SELECT 1 FROM flow_native_v1.trigger_evaluation_request r
                      WHERE (r.trigger_key, r.request_key) = (i.trigger_key, i.request_key))
)
