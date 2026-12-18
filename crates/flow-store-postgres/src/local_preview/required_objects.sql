-- Check the dedicated preview's marker, readiness, expiry and outbox paths.
-- Transactions set search_path to pg_catalog, so deparsed table names are
-- qualified. These are logical definitions, independent of restored OIDs.
SELECT NOT EXISTS (
    SELECT 1 FROM (VALUES ('linked', 3, 'boolean'::regtype, true),
                         ('ordinary_input_bindings', 4, 'bytea'::regtype, false),
                         ('ordinary_inputs_sealed', 5, 'boolean'::regtype, true),
                         ('run_cancel_requested_ms', 6, 'bigint'::regtype, false),
                         ('task_budget_ms', 7, 'integer'::regtype, false),
                         ('exchange_budget_ms', 8, 'integer'::regtype, false),
                         ('staging_budget_ms', 9, 'integer'::regtype, false))
        required(name, position, kind, required_value)
    WHERE NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class r ON r.oid = a.attrelid
        WHERE r.oid = to_regclass('flow_native_v1.local_preview_v1')
          AND r.relkind = 'r' AND r.relpersistence = 'p'
          AND a.attname = required.name AND a.attnum = required.position AND a.atttypid = required.kind
          AND a.attnotnull = required.required_value AND NOT a.attisdropped)
) AND EXISTS (
    SELECT 1 FROM pg_catalog.pg_constraint
    WHERE conrelid = to_regclass('flow_native_v1.local_preview_v1')
      AND conname = 'ordinary_inputs_pin' AND contype = 'c' AND convalidated
      AND pg_get_expr(conbin, conrelid) =
          '((ordinary_inputs_sealed = (ordinary_input_bindings IS NOT NULL)) AND ((NOT ordinary_inputs_sealed) OR ((NOT linked) AND ((octet_length(ordinary_input_bindings) >= 1) AND (octet_length(ordinary_input_bindings) <= 16777216)))))'
) AND EXISTS (
    SELECT 1 FROM pg_catalog.pg_trigger t
    JOIN pg_catalog.pg_proc f ON f.oid = t.tgfoid
    JOIN pg_catalog.pg_language l ON l.oid = f.prolang
    WHERE t.tgrelid = to_regclass('flow_native_v1.local_preview_v1')
      AND t.tgname = 'ordinary_inputs_immutable' AND NOT t.tgisinternal AND t.tgtype = 19
      AND t.tgattr::text = '3 4 5' AND t.tgqual IS NULL AND t.tgnargs = 0
      AND (t.tgenabled = 'A' OR (t.tgenabled = 'O' AND current_setting('session_replication_role') <> 'replica'))
      AND f.oid = to_regprocedure('flow_native_v1.keep_ordinary_inputs()')
      AND l.lanname = 'plpgsql' AND f.prorettype = 'trigger'::regtype
      AND f.proconfig = ARRAY['search_path=pg_catalog']
      AND btrim(f.prosrc, E'\n') = $body$BEGIN
    IF OLD.ordinary_inputs_sealed THEN
        RAISE EXCEPTION 'ordinary input bindings are immutable';
    END IF;
    RETURN NEW;
END;$body$
) AND EXISTS (
    SELECT 1 FROM pg_catalog.pg_constraint
    WHERE conrelid = to_regclass('flow_native_v1.local_preview_v1')
      AND conname = 'run_cancellation_intent' AND contype = 'c' AND convalidated
      AND pg_get_expr(conbin, conrelid) =
          '((run_cancel_requested_ms IS NULL) OR (run_cancel_requested_ms > 0))'
) AND EXISTS (
    SELECT 1 FROM pg_catalog.pg_trigger t
    JOIN pg_catalog.pg_proc f ON f.oid = t.tgfoid
    JOIN pg_catalog.pg_language l ON l.oid = f.prolang
    WHERE t.tgrelid = to_regclass('flow_native_v1.local_preview_v1')
      AND t.tgname = 'run_cancellation_immutable' AND NOT t.tgisinternal AND t.tgtype = 19
      AND t.tgattr::text = '6' AND t.tgqual IS NULL AND t.tgnargs = 0
      AND (t.tgenabled = 'A' OR (t.tgenabled = 'O' AND current_setting('session_replication_role') <> 'replica'))
      AND f.oid = to_regprocedure('flow_native_v1.keep_run_cancellation()')
      AND l.lanname = 'plpgsql' AND f.prorettype = 'trigger'::regtype
      AND f.proconfig = ARRAY['search_path=pg_catalog']
      AND btrim(f.prosrc, E'\n') = $body$BEGIN
    IF OLD.run_cancel_requested_ms IS NOT NULL THEN
        RAISE EXCEPTION 'run cancellation intent is immutable';
    END IF;
    RETURN NEW;
END;$body$
) AND EXISTS (
    SELECT 1 FROM pg_catalog.pg_constraint
    WHERE conrelid = to_regclass('flow_native_v1.local_preview_v1')
      AND conname = 'plan_budgets' AND contype = 'c' AND convalidated
      AND pg_get_expr(conbin, conrelid) =
          '(((task_budget_ms IS NULL) AND (exchange_budget_ms IS NULL) AND (staging_budget_ms IS NULL)) OR (((task_budget_ms >= 1000) AND (task_budget_ms <= 86400000)) AND ((exchange_budget_ms >= 1000) AND (exchange_budget_ms <= 60000)) AND ((staging_budget_ms >= 10) AND (staging_budget_ms <= (exchange_budget_ms * 6)))))'
) AND EXISTS (
    SELECT 1 FROM pg_catalog.pg_trigger t
    JOIN pg_catalog.pg_proc f ON f.oid = t.tgfoid
    JOIN pg_catalog.pg_language l ON l.oid = f.prolang
    WHERE t.tgrelid = to_regclass('flow_native_v1.local_preview_v1')
      AND t.tgname = 'plan_budgets_immutable' AND NOT t.tgisinternal AND t.tgtype = 19
      AND t.tgattr::text = '7 8 9' AND t.tgqual IS NULL AND t.tgnargs = 0
      AND (t.tgenabled = 'A' OR (t.tgenabled = 'O' AND current_setting('session_replication_role') <> 'replica'))
      AND f.oid = to_regprocedure('flow_native_v1.keep_plan_budgets()')
      AND l.lanname = 'plpgsql' AND f.prorettype = 'trigger'::regtype
      AND f.proconfig = ARRAY['search_path=pg_catalog']
      AND btrim(f.prosrc, E'\n') = $body$BEGIN
    IF OLD.task_budget_ms IS NOT NULL THEN
        RAISE EXCEPTION 'ordinary plan budgets are immutable';
    END IF;
    RETURN NEW;
END;$body$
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
