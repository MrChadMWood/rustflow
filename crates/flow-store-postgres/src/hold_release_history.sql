SELECT r.run, r.revision, r.task, r.released, x.*, coalesce(a.succeeded, false) AS succeeded,
       (u.original_attempt IS NOT NULL OR du.attempt IS NOT NULL OR ou.hold_generation IS NOT NULL) AS transferred,
       EXISTS (SELECT 1 FROM flow_native_v1.once_reconciliation o
               WHERE o.hold_generation = r.generation AND o.replacement_commit IS NOT NULL
                 AND o.commit_id = a.commit_id) AS adopted,
       EXISTS (SELECT 1 FROM flow_native_v1.deployment_incarnation k
               WHERE k.id = x.authority) AS authority_retained,
       (x.release_generation > r.generation
        AND x.release_generation <= (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END
                                      FROM flow_native_v1.write_reservation_generation_seq)
        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation other
                        WHERE other.generation = x.release_generation)) AS generation_valid
FROM flow_native_v1.write_reservation r
LEFT JOIN flow_native_v1.write_exclusion_release x ON x.hold_generation = r.generation
LEFT JOIN flow_native_v1.dispatch_gate_seal s ON s.hold_generation = r.generation
LEFT JOIN flow_native_v1.non_start_use u ON u.original_attempt = s.attempt
LEFT JOIN flow_native_v1.deliberate_repeat d0 ON d0.hold_generation = r.generation
LEFT JOIN flow_native_v1.deliberate_repeat_use du ON du.attempt = d0.attempt
LEFT JOIN flow_native_v1.once_recovery_use ou ON ou.hold_generation = r.generation
LEFT JOIN flow_native_v1.acceptance a ON (a.run,a.revision,a.task) = (r.run,r.revision,r.task)
