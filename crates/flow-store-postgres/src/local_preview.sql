SELECT i.run, i.revision, i.task, i.inputs, i.predecessors, i.epoch, i.ordinary_retry_delay_ms,
       i.ordinary_retry_max, i.ordinary_retry_exponential, i.placement,
       i.state AS invocation_state, t.id AS attempt_id, t.state AS attempt_state,
       t.worker, t.deadline_ms, i.deadline_at_ms, i.retry_safe, a.commit_id, a.succeeded, a.outcome,
       t.state = 'retry_scheduled' AS scheduled, t.retry_recorded_ms, t.retry_eligible_ms,
       r.state = 'retry_scheduled' AS prior_scheduled, r.retry_recorded_ms AS prior_recorded_ms,
       r.retry_eligible_ms AS prior_eligible_ms,
       CASE WHEN octet_length(a.bundle) <= CASE WHEN starts_with(i.required_outputs, $11::text) THEN $12::int
                                                WHEN $6::text IS NULL AND NOT a.named_bundle THEN 512 ELSE $7::int END
            THEN a.bundle END AS bundle,
       coalesce(starts_with(i.required_outputs, $11::text), false) AS asset,
       i.output_contract = $5 AS artifacts, i.checkpoint_v1, j.rule AS terminal_rule,
       t.preview_completion IS NOT NULL AS prepared_completion,
       (f.state IS NOT DISTINCT FROM 'deferred' OR EXISTS (
            SELECT 1 FROM flow_native_v1.ordinary_deferral d
            WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task)
        )) AS deferral_witness,
       (i.definition = i.revision
        AND i.named_only = (i.task IS NOT DISTINCT FROM $10::text)
        AND i.named_only = (i.named_returns IS NOT NULL)
        AND CASE WHEN i.named_only THEN true
                 -- An ordinary asset task's own digest is checked with its retained pin.
                 WHEN starts_with(i.required_outputs, $11::text) THEN true
                                         WHEN $6 IS NULL THEN i.output_contract IN ($1, $5)
                                         ELSE i.output_contract = $6 END
        AND (NOT i.retry_safe OR (
            i.deadline_at_ms IS NULL AND i.ordinary_retry_delay_ms IS NULL
            AND NOT i.named_only AND i.named_returns IS NULL
            -- A checkpoint root's deferred first epoch and expired
            -- continuations are validated with its retained checkpoint,
            -- including the placed consumer of a managed-object graph.
            AND (($8::boolean AND i.output_contract = $1
                  AND (i.checkpoint_v1 OR (SELECT count(*) FROM flow_native_v1.attempt p
                       WHERE (p.run, p.revision, p.task) = (i.run, i.revision, i.task)
                         AND p.epoch < i.epoch AND p.state = 'expired') = greatest(i.epoch - 1, 0)))
                 OR (i.checkpoint_v1 AND $4::bigint IS NOT NULL AND i.output_contract = $6))))
        -- A declared once-only task is ungated, Hold, unplaced, without
        -- retry, cutoff or checkpoint, and declares only complete asset scopes.
        AND CASE WHEN i.once_only THEN
                i.scope_count > 0 AND $4::bigint IS NULL AND $6::text IS NULL
                AND i.output_contract = $1 AND NOT i.retry_safe AND i.epoch <= 1
                AND i.ordinary_retry_delay_ms IS NULL AND i.deadline_at_ms IS NULL
                AND NOT i.checkpoint_v1 AND NOT i.named_only AND i.named_returns IS NULL
                AND i.scope_count = (SELECT count(*) FROM flow_native_v1.declared_write d
                    WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task) AND d.kind = 'asset')
                AND i.scope_count = (SELECT count(*) FROM flow_native_v1.declared_write d
                    WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task))
            -- An ordinary asset task in a fresh unconfigured graph declares
            -- every slot of its pin as a whole-asset scope; no other route.
            WHEN starts_with(i.required_outputs, $11::text) THEN
                i.scope_count > 0 AND $4::bigint IS NULL AND i.placement IS NULL
                AND NOT i.retry_safe AND i.epoch <= 1
                AND i.ordinary_retry_delay_ms IS NULL AND i.deadline_at_ms IS NULL
                AND NOT i.checkpoint_v1 AND NOT i.named_only AND i.named_returns IS NULL
                AND i.scope_count = (SELECT count(*) FROM flow_native_v1.declared_write d
                    WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task) AND d.kind = 'asset')
                AND i.scope_count = (SELECT count(*) FROM flow_native_v1.declared_write d
                    WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task))
            ELSE i.scope_count = 0 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.declared_write d
                        WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task)) END
        AND i.protected_binding IS NULL
        AND (i.required_outputs IS NULL OR starts_with(i.required_outputs, $11::text))
        AND i.capture_contract IS NULL AND i.consumption_contract IS NULL
        AND i.protected_consumption IS NULL AND NOT i.gated_dispatch
        AND (i.deadline_at_ms IS NULL OR (i.deadline_at_ms > 0 AND (
            $6::text IS NOT NULL OR ($8::boolean AND $4::bigint IS NULL AND i.output_contract = $1
                AND (i.epoch <= 1 OR i.checkpoint_v1) AND NOT i.retry_safe AND i.ordinary_retry_delay_ms IS NULL
                AND NOT i.named_only AND i.named_returns IS NULL))))
        AND NOT EXISTS (
            SELECT 1 FROM flow_native_v1.attempt h
            JOIN flow_native_v1.worker w ON w.incarnation = h.worker
            WHERE (h.run, h.revision, h.task) = (i.run, i.revision, i.task)
            AND (h.epoch > i.epoch
                 -- A configured attempt that completed, deferred, or scheduled
                 -- its retry, under an earlier incarnation before a deliberate
                 -- restore activation stays attributed to that incarnation, as
                 -- do a retry-safe checkpoint root's ended attempts.
                 OR (((i.retry_safe AND NOT i.checkpoint_v1) OR h.state = 'active'
                      OR ($4::bigint IS NOT NULL AND h.state NOT IN ('complete', 'retry_scheduled', 'deferred')))
                     AND w.deployment <> $3::text)
                 OR (i.retry_safe AND h.state = 'expired'
                     AND (h.deadline_ms > $9::bigint
                          OR (h.epoch < i.epoch AND h.deadline_ms >= t.deadline_ms)))
                 OR (h.placement_revision IS NULL) <> ($4::bigint IS NULL)
                 OR h.placement_revision > $4::bigint OR h.dispatch_gate IS NOT NULL
                 OR h.id !~ '^[a-zA-Z0-9_.:-]{1,128}$' OR h.worker !~ '^[a-zA-Z0-9_.:-]{1,128}$'
                 OR h.deadline_ms <= 0 OR h.deadline_ms > i.deadline_at_ms
                 OR (NOT i.once_only AND NOT coalesce(starts_with(i.required_outputs, $11::text), false)
                     AND EXISTS (SELECT 1 FROM flow_native_v1.write_reservation r
                            WHERE (r.run, r.revision, r.task, r.epoch) = (h.run, h.revision, h.task, h.epoch)))
                 OR EXISTS (SELECT 1 FROM flow_native_v1.protected_key k
                            WHERE (k.run, k.revision, k.task, k.epoch) = (h.run, h.revision, h.task, h.epoch))
                 -- Only the single once admission retains guards.
                 OR (i.once_only AND h.epoch <> 1)
                 OR (EXISTS (SELECT 1 FROM flow_native_v1.once_guard g WHERE g.attempt = h.id)
                     <> (i.once_only AND h.epoch = 1))))
       ) AS ordinary,
       (a.attempt = t.id AND NOT a.captured AND NOT a.reconciled AND a.consumption IS NULL
        AND a.bundled = a.succeeded AND a.bundled = (a.bundle IS NOT NULL)
        AND a.named_bundle = (i.named_only AND a.succeeded)
        AND CASE WHEN i.deadline_at_ms IS NULL THEN a.cutoff_accepted_at_ms IS NULL
                 ELSE a.cutoff_accepted_at_ms > 0 AND a.cutoff_accepted_at_ms < t.deadline_ms
                      AND t.deadline_ms <= i.deadline_at_ms END IS TRUE) AS ordinary_acceptance
FROM flow_native_v1.invocation i
LEFT JOIN flow_native_v1.preview_all_done j USING (run, revision, task)
LEFT JOIN flow_native_v1.attempt t
    ON (t.run, t.revision, t.task, t.epoch) = (i.run, i.revision, i.task, i.epoch)
LEFT JOIN flow_native_v1.attempt f
    ON (f.run, f.revision, f.task, f.epoch) = (i.run, i.revision, i.task, 1)
LEFT JOIN flow_native_v1.attempt r
    ON (r.run, r.revision, r.task, r.epoch) = (i.run, i.revision, i.task, i.epoch - 1)
LEFT JOIN flow_native_v1.acceptance a
    ON (a.run, a.revision, a.task) = (i.run, i.revision, i.task)
-- A derived once replacement is checked against its original's recorded
-- deliberate repeat by the once-recovery history, not as a plan task.
WHERE i.run <> 'local-preview-repeat-v1'
ORDER BY i.run, i.revision, i.task LIMIT $2
