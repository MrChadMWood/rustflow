-- Additional checks for a stock local-CAS JSON cut, configured ($2) or not.
-- Every task is complete, cancelled before dispatch, or queued without any
-- dispatch. History may span earlier restore activations; the common
-- closed-preview and native restore scans still validate structural history,
-- receipts and the recorded incarnation of every worker.
SELECT EXISTS (SELECT 1 FROM flow_native_v1.deployment_incarnation WHERE id = $1)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                   WHERE NOT (state = 'complete' OR (state IN ('cancelled', 'ready') AND epoch = 0))
                     OR deadline_at_ms IS NOT NULL
                     OR named_only OR named_returns IS NOT NULL)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt
                   WHERE state NOT IN ('complete', 'retry_scheduled')
                      OR (placement_revision IS NULL) = $2::boolean)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt a JOIN flow_native_v1.attempt b USING (run, revision, task)
                   WHERE b.epoch = a.epoch + 1 AND b.placement_revision < a.placement_revision)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance
                   WHERE commit_id <> 'local:' || attempt OR named_bundle)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker_checkpoint)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_registration)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_admission)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.history_batch)
