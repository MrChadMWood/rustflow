-- This slice keeps terminal one-attempt scalars, including original holds.
-- A held prepared outcome needs its own evidence validator.
SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE deployment <> $1)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                   WHERE output_contract <> $2 OR deadline_at_ms IS NOT NULL
                      OR retry_safe OR ordinary_retry_delay_ms IS NOT NULL
                      OR NOT (state = 'complete' AND epoch = 1
                              OR state IN ('held', 'cancel_held') AND epoch = 1
                              OR state = 'cancelled' AND epoch = 0))
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt
                   WHERE placement_revision IS NULL
                      OR NOT (state = 'complete' AND preview_completion IS NOT NULL
                              OR state = 'held' AND preview_completion IS NULL))
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance
                   WHERE commit_id <> 'local:' || attempt OR named_bundle)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker_checkpoint)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_registration)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_admission)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.history_batch)
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.invocation i
       LEFT JOIN flow_native_v1.scheduling_domain_member m USING (run, revision, task)
       WHERE m.domain IS NULL
   )
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.scheduling_domain d
       LEFT JOIN flow_native_v1.scheduling_domain_generation g
         ON (g.domain, g.generation) = (d.domain, d.generation)
       WHERE g.generation IS NULL OR g.owner IS DISTINCT FROM d.owner OR g.draining <> d.draining
   )
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.scheduling_domain_generation g
       JOIN flow_native_v1.scheduling_domain d USING (domain)
       LEFT JOIN flow_native_v1.scheduling_domain_generation p
         ON (p.domain, p.generation) = (g.domain, g.generation - 1)
       WHERE g.generation > d.generation
          OR (g.generation = 1 AND g.placement_revision <> 1)
          OR (g.generation > 1 AND (p.generation IS NULL OR NOT p.draining OR g.owner IS NULL
                                   OR g.placement_revision < p.placement_revision))
   )
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.attempt a
       LEFT JOIN flow_native_v1.scheduling_domain_admission p ON p.attempt = a.id
       LEFT JOIN flow_native_v1.scheduling_domain_member m USING (run, revision, task)
       LEFT JOIN flow_native_v1.scheduling_domain_generation g
         ON (g.domain, g.generation) = (p.domain, p.generation)
       LEFT JOIN flow_native_v1.scheduling_domain_generation n
         ON (n.domain, n.generation) = (p.domain, p.generation + 1)
       WHERE g.generation IS NULL OR p.domain IS DISTINCT FROM m.domain
          OR g.owner IS DISTINCT FROM a.worker
          OR a.placement_revision < g.placement_revision
          OR a.placement_revision > n.placement_revision
   )
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.scheduling_domain_generation n
       JOIN flow_native_v1.scheduling_domain_generation p
         ON (p.domain, p.generation) = (n.domain, n.generation - 1)
       JOIN flow_native_v1.worker old_worker ON old_worker.incarnation = p.owner
       JOIN flow_native_v1.worker new_worker ON new_worker.incarnation = n.owner
       JOIN flow_native_v1.scheduling_domain_generation other ON other.owner = p.owner
       WHERE n.registered AND old_worker.logical_id = new_worker.logical_id AND other.domain <> n.domain
         AND other.placement_revision < n.placement_revision
         AND NOT EXISTS (
             SELECT 1 FROM flow_native_v1.scheduling_domain_generation later
             WHERE later.domain = other.domain AND later.generation > other.generation
               AND later.placement_revision < n.placement_revision
         )
   )
