-- Closed installed-preview history. Check this before projecting a bounded
-- plan or interpreting acceptance bundles. The normal schema's keys and
-- validated foreign keys remain the base of the retained history checks.
SELECT ($2::boolean OR NOT EXISTS (SELECT 1 FROM flow_native_v1.placement_policy))
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.trigger_head)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.trigger_evaluation)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.trigger_request_intent)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.trigger_evaluation_request)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.trigger_logical_run)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.catalog_task_cut)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.capture_source)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.source_capture)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.retention_gap)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.consumed_input)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.consumption_reconciliation)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_anchor)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.declared_write)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_exclusion_release)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.protected_key)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.once_guard)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.once_recovery)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.once_recovery_use)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.dispatch_gate_seal)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.non_start_eligibility)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.non_start_use)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.deliberate_repeat)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.deliberate_repeat_use)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.held_resolution)
   AND NOT EXISTS (
       SELECT 1 FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_namespace n ON n.oid = c.connamespace
       WHERE n.nspname = 'flow_native_v1' AND NOT c.convalidated)
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.invocation i
       WHERE i.task !~ '^[a-zA-Z_][a-zA-Z0-9_]{0,63}$'
          OR (i.epoch > 1
              AND NOT (i.ordinary_retry_delay_ms IS NOT NULL AND i.epoch <= i.ordinary_retry_max + 1)
              -- A checkpoint continuation, or a retry-safe root's re-entries.
              AND NOT ($3::boolean AND i.checkpoint_v1
                       AND (i.epoch = 2 OR (i.retry_safe AND i.epoch <= 4))))
          OR array_ndims(i.predecessors) > 1 OR array_lower(i.predecessors, 1) <> 1
          OR (NOT $1::boolean AND i.state = 'active'))
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.attempt a
       WHERE (a.state = 'expired' AND NOT ($3::boolean AND EXISTS (
                  SELECT 1 FROM flow_native_v1.invocation r
                  WHERE (r.run, r.revision, r.task) = (a.run, a.revision, a.task)
                    AND r.checkpoint_v1 AND r.retry_safe)))
          OR (NOT $1::boolean AND a.state = 'active')
          OR (a.state = 'retry_scheduled' AND a.retry_recorded_ms >= a.deadline_ms))
