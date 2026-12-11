-- Restore is narrower than inspection. The graph and receipt proof already
-- established the producer's exact declared scope and accepted bundle.
-- The retained anchors must match that declaration; no other control route
-- or recovery history belongs to this materialization ledger.
SELECT (SELECT count(*) FROM (SELECT 1 FROM flow_native_v1.declared_write LIMIT 5) d) = $1
   AND (SELECT count(*) FROM (SELECT 1 FROM flow_native_v1.write_anchor LIMIT 5) a) = $1
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_anchor a
                   WHERE NOT EXISTS (SELECT 1 FROM flow_native_v1.declared_write d
                                     WHERE (d.kind, d.name) = (a.kind, a.name)))
   AND to_regclass('flow_native_v1.preview_rerun_link') IS NULL
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.placement_policy)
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
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker_checkpoint)
   AND NOT EXISTS (
       SELECT 1 FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_namespace n ON n.oid = c.connamespace
       WHERE n.nspname = 'flow_native_v1' AND NOT c.convalidated)
