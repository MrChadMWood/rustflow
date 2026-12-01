-- Check the dedicated preview's readiness, expiry and outbox access paths.
-- Transactions set search_path to pg_catalog, so deparsed table names are
-- qualified. These are logical definitions, independent of restored OIDs.
SELECT EXISTS (
    -- Earlier preview markers did not independently record the linked mode.
    SELECT 1 FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_class r ON r.oid = a.attrelid
    WHERE r.oid = to_regclass('flow_native_v1.local_preview_v1')
      AND r.relkind = 'r' AND r.relpersistence = 'p'
      AND a.attname = 'linked' AND a.atttypid = 'boolean'::regtype
      AND a.attnotnull AND NOT a.attisdropped
) AND NOT EXISTS (
    SELECT 1 FROM (VALUES
        ('invocation_ready', 'invocation',
         'CREATE INDEX invocation_ready ON flow_native_v1.invocation USING btree (run, revision, task) WHERE ((state = ANY (ARRAY[''ready''::text, ''retry_waiting''::text])) AND (protected_binding IS NULL) AND (NOT once_only))'),
        ('attempt_expiry', 'attempt',
         'CREATE INDEX attempt_expiry ON flow_native_v1.attempt USING btree (deadline_ms, run, revision, task) WHERE (state = ''active''::text)'),
        ('outcome_pending', 'outcome_outbox',
         'CREATE INDEX outcome_pending ON flow_native_v1.outcome_outbox USING btree (commit_id) WHERE pending')
    ) required(index_name, table_name, definition)
    WHERE NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class r ON r.oid = i.indrelid
        WHERE i.indexrelid = to_regclass('flow_native_v1.' || required.index_name)
          AND r.oid = to_regclass('flow_native_v1.' || required.table_name)
          AND r.relkind = 'r' AND r.relpersistence = 'p'
          AND i.indisvalid AND i.indisready AND i.indislive
          AND pg_get_indexdef(i.indexrelid) = required.definition
    )
) AND EXISTS (
    -- tgtype 5 is AFTER INSERT FOR EACH ROW. Only a trigger enabled for
    -- ordinary origin sessions (or always) can enqueue the next receipt.
    SELECT 1 FROM pg_catalog.pg_trigger t
    JOIN pg_catalog.pg_class r ON r.oid = t.tgrelid
    JOIN pg_catalog.pg_proc f ON f.oid = t.tgfoid
    JOIN pg_catalog.pg_language l ON l.oid = f.prolang
    WHERE r.oid = to_regclass('flow_native_v1.acceptance')
      AND r.relkind = 'r' AND r.relpersistence = 'p'
      AND t.tgname = 'accepted_outbox' AND NOT t.tgisinternal AND t.tgtype = 5
      AND t.tgqual IS NULL AND t.tgnargs = 0
      AND (t.tgenabled = 'A' OR (t.tgenabled = 'O' AND current_setting('session_replication_role') <> 'replica'))
      AND f.oid = to_regprocedure('flow_native_v1.enqueue_outcome()')
      AND l.lanname = 'plpgsql' AND f.prorettype = 'trigger'::regtype
      AND f.proconfig = ARRAY['search_path=pg_catalog']
      AND btrim(f.prosrc, E'\n') = $body$BEGIN
    INSERT INTO flow_native_v1.outcome_outbox (commit_id) VALUES (NEW.commit_id);
    RETURN NULL;
END;$body$
);
