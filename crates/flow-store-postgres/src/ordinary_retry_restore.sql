-- Retry audit is not an acceptance, but must match both the exact timed
-- policy and the retained attempt sequence, including on an inactive copy.
-- Attempt n records retry ordinal n; its delay follows the pinned backoff.
SELECT NOT EXISTS (
    SELECT 1 FROM flow_native_v1.invocation i
    LEFT JOIN flow_native_v1.acceptance c ON (c.run, c.revision, c.task) = (i.run, i.revision, i.task)
    WHERE (i.ordinary_retry_delay_ms IS NULL AND EXISTS (
               SELECT 1 FROM flow_native_v1.attempt f
               WHERE (f.run, f.revision, f.task) = (i.run, i.revision, i.task)
                 AND f.state = 'retry_scheduled'))
       OR (i.ordinary_retry_delay_ms IS NOT NULL AND (
           $1::text <> $2::text OR i.output_contract <> $3::text
           OR i.epoch > i.ordinary_retry_max + 1
           -- Every earlier attempt scheduled exactly its own retry, and the
           -- next attempt of the same deployment started after eligibility.
           OR (SELECT count(*) FROM flow_native_v1.attempt f
               JOIN flow_native_v1.attempt r
                 ON (r.run, r.revision, r.task, r.epoch) = (f.run, f.revision, f.task, f.epoch + 1)
               JOIN flow_native_v1.worker fw ON fw.incarnation = f.worker
               JOIN flow_native_v1.worker rw ON rw.incarnation = r.worker
               WHERE (f.run, f.revision, f.task) = (i.run, i.revision, i.task)
                 AND f.epoch < i.epoch AND f.state = 'retry_scheduled'
                 AND r.deadline_ms > f.retry_eligible_ms AND fw.deployment = rw.deployment)
              <> greatest(i.epoch - 1, 0)
           OR EXISTS (SELECT 1 FROM flow_native_v1.attempt f
                      WHERE (f.run, f.revision, f.task) = (i.run, i.revision, i.task)
                        AND f.state = 'retry_scheduled'
                        AND (f.epoch > i.ordinary_retry_max
                             OR f.retry_eligible_ms - CASE WHEN i.ordinary_retry_exponential
                                    THEN least(i.ordinary_retry_delay_ms::bigint << (f.epoch - 1)::integer, 60000)
                                    ELSE i.ordinary_retry_delay_ms END <> f.retry_recorded_ms
                             OR c.attempt = f.id))
           OR (i.epoch >= 1 AND i.state = 'ready')
           OR EXISTS (SELECT 1 FROM flow_native_v1.attempt a
                      WHERE (a.run, a.revision, a.task) = (i.run, i.revision, i.task)
                        AND (a.placement_revision IS NOT NULL OR a.dispatch_gate IS NOT NULL))
           OR (c.attempt IS NOT NULL AND (c.captured OR c.reconciled OR c.consumption IS NOT NULL
               OR (c.succeeded AND NOT c.bundled)
               OR (NOT c.succeeded AND c.outcome <> ALL($4::text[]))))
       ))
)
