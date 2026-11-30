SELECT r.run, r.revision, r.task, r.epoch, x.*, a.attempt, a.consumption, a.outcome,
       i.protected_consumption, i.consumption_contract, i.protected_binding, i.inputs, i.output_contract,
       (a.reconciled AND a.succeeded AND a.consumption IS NOT NULL
        AND (a.run, a.revision, a.task, a.attempt) = (r.run, r.revision, r.task, t.id)
        AND r.released AND t.state = 'complete' AND i.state = 'complete'
        AND assessed.hold_generation IS NULL AND k.id IS NOT NULL AND o.commit_id IS NOT NULL) IS TRUE AS valid
FROM flow_native_v1.consumption_reconciliation x
LEFT JOIN flow_native_v1.write_reservation r ON r.generation = x.hold_generation
LEFT JOIN flow_native_v1.attempt t ON (t.run, t.revision, t.task, t.epoch) = (r.run, r.revision, r.task, r.epoch)
LEFT JOIN flow_native_v1.invocation i ON (i.run, i.revision, i.task, i.epoch) = (r.run, r.revision, r.task, r.epoch)
LEFT JOIN flow_native_v1.acceptance a ON a.commit_id = x.commit_id
LEFT JOIN flow_native_v1.outcome_outbox o ON o.commit_id = x.commit_id
LEFT JOIN flow_native_v1.write_exclusion_release assessed ON assessed.hold_generation = x.hold_generation
LEFT JOIN flow_native_v1.deployment_incarnation k ON k.id = x.authority
