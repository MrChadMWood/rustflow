-- The caller has already checked the graph bindings and counted validated
-- ordinary attempts/receipts. An admitted check adds only its exact declaration;
-- reservations and write generation still belong only to the producer.
SELECT d.active, coalesce((
    d.namespace = ?1 AND d.incarnation = ?2 AND d.preview_rerun_digest IS NULL
    AND i.scope_count = ?4 AND i.required_outputs = ?3
    AND i.capture_contract IS NULL AND i.consumption_contract IS NULL
    AND i.protected_binding IS NULL AND i.protected_consumption IS NULL
    AND i.gated_dispatch = 0 AND i.gated_recipe IS NULL
    AND i.once_only = 0 AND i.combined_plan IS NULL
    AND (SELECT count(*) FROM deployment_history) = 1
    AND EXISTS (SELECT 1 FROM deployment_history WHERE sequence = 1
        AND incarnation = d.incarnation AND generation_floor = 0)
    AND (SELECT count(*) FROM attempt) = i.epoch + ?8
    AND (SELECT count(*) FROM declared_write) = ?4 + ?10
    AND (SELECT count(*) FROM write_reservation) = i.epoch
    AND (SELECT highwater FROM write_generation WHERE singleton = 1) = i.epoch
    AND (SELECT count(*) FROM accepted) = (i.state = 'accepted') + ?9
    AND (SELECT count(*) FROM outcome_outbox) = (i.state = 'accepted') + ?9
    AND NOT EXISTS (SELECT 1 FROM preview_rerun_link)
    AND NOT EXISTS (SELECT 1 FROM preview_placement)
    AND NOT EXISTS (SELECT 1 FROM placement_policy)
    AND NOT EXISTS (SELECT 1 FROM preview_retry_failure)
    AND NOT EXISTS (SELECT 1 FROM hold_release)
    AND NOT EXISTS (SELECT 1 FROM held_resolution)
    AND NOT EXISTS (SELECT 1 FROM source_capture)
    AND NOT EXISTS (SELECT 1 FROM consumed_input)
    AND NOT EXISTS (SELECT 1 FROM trigger_evaluation)
    AND NOT EXISTS (SELECT 1 FROM trigger_request_intent)
    AND NOT EXISTS (SELECT 1 FROM catalog_task_cut)
), 0)
FROM deployment d CROSS JOIN invocation i WHERE d.singleton = 1 AND (i.run, i.revision, i.task) = (?5,?6,?7)
