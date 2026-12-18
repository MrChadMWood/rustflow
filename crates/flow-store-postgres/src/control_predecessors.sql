-- Only the current ordinary acceptance and its ended dispatch can settle a parent.
-- Match the field order used by receipt(), with a bounded scalar or object
-- reference bundle afterward ($5 bytes).
SELECT a.run, a.revision, a.task, t.worker, t.id, t.epoch,
       w.deployment, a.commit_id, a.succeeded, a.outcome,
       CASE WHEN octet_length(a.bundle) <= $5 THEN a.bundle END, a.bundled
FROM flow_native_v1.acceptance a
JOIN flow_native_v1.invocation i USING (run, revision, task)
JOIN flow_native_v1.attempt t
  ON (t.run, t.revision, t.task, t.id, t.epoch) = (a.run, a.revision, a.task, a.attempt, i.epoch)
JOIN flow_native_v1.worker w ON w.incarnation = t.worker
-- Only the physically bound active deployment settles parents (lib.rs physical_binding!).
JOIN flow_native_v1.deployment d ON d.singleton AND d.active AND d.incarnation = w.deployment
  AND d.physical_binding = (SELECT c.system_identifier::text || ':' || db.oid::text || ':'
                 || pg_catalog.to_regclass('flow_native_v1.deployment')::oid::text
            FROM pg_catalog.pg_control_system() c
            CROSS JOIN pg_catalog.pg_database db
           WHERE db.datname = pg_catalog.current_database())
WHERE a.run = $1 AND a.revision = $2 AND a.task = ANY($3)
  AND i.state = 'complete' AND t.state = 'complete' AND t.deadline_ms > 0
  AND i.definition = i.revision AND i.output_contract = $4
  AND i.placement IS NULL AND NOT i.retry_safe AND i.scope_count = 0
  AND i.protected_binding IS NULL AND i.required_outputs IS NULL AND i.capture_contract IS NULL
  AND i.consumption_contract IS NULL AND i.protected_consumption IS NULL
  AND NOT i.gated_dispatch AND NOT i.once_only AND NOT i.checkpoint_v1
  AND NOT i.named_only AND i.named_returns IS NULL
  AND t.placement_revision IS NULL AND t.dispatch_gate IS NULL
  AND NOT a.reconciled AND NOT a.captured AND NOT a.named_bundle
  AND a.consumption IS NULL
  -- A cutoff parent (object graphs only) settles only on a result accepted
  -- before its pinned cutoff, under a lease that never passed it.
  AND CASE WHEN i.deadline_at_ms IS NULL THEN a.cutoff_accepted_at_ms IS NULL
           ELSE a.cutoff_accepted_at_ms > 0 AND a.cutoff_accepted_at_ms < t.deadline_ms
                AND t.deadline_ms <= i.deadline_at_ms END IS TRUE
  AND a.bundled = a.succeeded AND a.bundled = (a.bundle IS NOT NULL)
  AND (t.epoch = 1 OR (t.epoch BETWEEN 2 AND i.ordinary_retry_max + 1 AND EXISTS (
      SELECT 1 FROM flow_native_v1.attempt f
      JOIN flow_native_v1.worker fw ON fw.incarnation = f.worker AND fw.deployment = w.deployment
      WHERE (f.run, f.revision, f.task, f.epoch) = (a.run, a.revision, a.task, t.epoch - 1)
        AND f.state = 'retry_scheduled' AND f.placement_revision IS NULL AND f.dispatch_gate IS NULL
        AND f.retry_eligible_ms - CASE WHEN i.ordinary_retry_exponential THEN least(i.ordinary_retry_delay_ms::bigint << (f.epoch - 1)::integer, 60000) ELSE i.ordinary_retry_delay_ms END = f.retry_recorded_ms
        AND f.retry_eligible_ms < t.deadline_ms
  )))
ORDER BY a.task
