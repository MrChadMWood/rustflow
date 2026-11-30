-- Retry audit is not an acceptance, but must match both the exact timed
-- policy and the retained attempt sequence, including on an inactive copy.
SELECT NOT EXISTS (
    SELECT 1 FROM flow_native_v1.invocation i
    LEFT JOIN flow_native_v1.attempt f ON (f.run, f.revision, f.task, f.epoch) = (i.run, i.revision, i.task, 1)
    LEFT JOIN flow_native_v1.attempt r ON (r.run, r.revision, r.task, r.epoch) = (i.run, i.revision, i.task, 2)
    LEFT JOIN flow_native_v1.acceptance c ON (c.run, c.revision, c.task) = (i.run, i.revision, i.task)
    WHERE (f.state = 'retry_scheduled' AND i.ordinary_retry_delay_ms IS NULL)
       OR (i.ordinary_retry_delay_ms IS NOT NULL AND (
           $1::text <> $2::text OR i.output_contract <> $3::text
           OR (i.epoch = 2 AND (f.state IS DISTINCT FROM 'retry_scheduled'
                               OR r.deadline_ms <= f.retry_eligible_ms OR f.worker IS NULL OR r.worker IS NULL
                               OR (SELECT deployment FROM flow_native_v1.worker WHERE incarnation = f.worker)
                                  <> (SELECT deployment FROM flow_native_v1.worker WHERE incarnation = r.worker)))
           OR (f.state = 'retry_scheduled'
               AND (f.retry_eligible_ms - i.ordinary_retry_delay_ms <> f.retry_recorded_ms OR c.attempt = f.id))
           OR (i.epoch = 1 AND i.state = 'ready')
           OR EXISTS (SELECT 1 FROM flow_native_v1.attempt a
                      WHERE (a.run, a.revision, a.task) = (i.run, i.revision, i.task)
                        AND (a.placement_revision IS NOT NULL OR a.dispatch_gate IS NOT NULL))
           OR (c.attempt IS NOT NULL AND (c.captured OR c.reconciled OR c.consumption IS NOT NULL
               OR (c.succeeded AND NOT c.bundled)
               OR (NOT c.succeeded AND (i.epoch <> 2 OR c.outcome <> $4::text))))
       ))
)
