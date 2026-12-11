-- Linked JSON has one original authority and exactly one accepted first
-- attempt per selected invocation. The shared history scan proves receipt
-- closure and successful prerequisites, including for accepted failures.
SELECT (SELECT count(*) FROM flow_native_v1.deployment_incarnation) = 1
   AND EXISTS (SELECT 1 FROM flow_native_v1.deployment_incarnation WHERE id = $1)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE deployment <> $1)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                   WHERE state <> 'complete' OR epoch <> 1
                      OR named_only OR named_returns IS NOT NULL)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance
                   WHERE commit_id <> 'local:' || attempt OR named_bundle)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker_checkpoint)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_registration)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_admission)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.history_batch)
