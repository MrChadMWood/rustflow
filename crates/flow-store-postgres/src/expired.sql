SELECT run, revision, task FROM flow_native_v1.attempt
WHERE state = 'active'
AND run <> 'local-materialization-v1'
AND deadline_ms <= floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint
ORDER BY deadline_ms, run, revision, task LIMIT $1
