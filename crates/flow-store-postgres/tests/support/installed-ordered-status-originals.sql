-- Independent oracle over the verified producer's exact native records.
WITH pins AS (
    SELECT i.run, i.revision, i.task, i.definition, i.state, d.namespace, d.incarnation,
           r.scope, r.recipe::json #>> '{1,exact}' AS selection,
           json_build_object('kind', 'initial', 'first',
               json_build_object('revision', s.initial_revision, 'commit', s.initial_commit)) AS ordering,
           (SELECT json_agg(json_build_object('kind', 'resource', 'resource', name) ORDER BY name)
              FROM flow_native_v1.declared_write
              WHERE (run,revision,task) = (i.run,i.revision,i.task) AND kind = 'resource') AS writes,
           json_build_object('deployment', json_build_object('namespace', d.namespace, 'incarnation', w.deployment),
               'invocation', json_build_object('run', i.run, 'revision', i.revision, 'task', i.task),
               'worker_incarnation', t.worker, 'attempt', t.id, 'epoch', t.epoch) AS fence,
           a.commit_id, a.outcome, a.succeeded, q.generation
    FROM flow_native_v1.ordered_capture_recipe r
    JOIN flow_native_v1.invocation i USING (run,revision,task)
    JOIN flow_native_v1.ordered_capture_scope s USING (scope)
    CROSS JOIN flow_native_v1.deployment d
    LEFT JOIN flow_native_v1.attempt t USING (run,revision,task,epoch)
    LEFT JOIN flow_native_v1.worker w ON w.incarnation = t.worker
    LEFT JOIN flow_native_v1.acceptance a ON a.attempt = t.id
    LEFT JOIN flow_native_v1.write_reservation q
        ON (q.run,q.revision,q.task,q.epoch) = (t.run,t.revision,t.task,t.epoch) AND NOT q.released
)
SELECT json_agg(json_build_object(
    'profile', json_build_object('version', 1, 'run', run, 'revision', revision, 'task', task,
        'definition', definition, 'namespace', namespace, 'incarnation', incarnation,
        'selection', selection, 'destination_scope', scope, 'order', ordering, 'writes', writes),
    'expected', CASE
        WHEN state = 'complete' AND succeeded THEN
            json_build_object('version', 1, 'status', 'accepted', 'launch_permitted', false,
                'receipt', json_build_object('completion', json_build_object(
                    'fence', fence, 'commit', commit_id, 'status', 'Succeeded', 'outcome', outcome)))
        WHEN state = 'held' AND commit_id IS NULL AND generation IS NOT NULL THEN
            json_build_object('version', 1, 'status', 'held', 'launch_permitted', false,
                'hold', json_build_object('fence', fence, 'generation', generation,
                    'reason', 'prior_dispatch_unresolved', 'writes', writes))
    END
) ORDER BY run) FROM pins;
