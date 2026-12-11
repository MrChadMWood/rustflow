SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE deadline_at_ms IS NOT NULL)
   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE output_contract <> $1)
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.attempt a
       LEFT JOIN flow_native_v1.worker w ON w.incarnation = a.worker
       WHERE w.deployment IS DISTINCT FROM $2)
   AND NOT EXISTS (
       SELECT 1 FROM flow_native_v1.acceptance WHERE cutoff_accepted_at_ms > $3)
   AND EXISTS (
       -- Refuse a loaded guard with the correct name but different semantics.
       SELECT 1 FROM pg_catalog.pg_trigger t
       JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
       JOIN pg_catalog.pg_language l ON l.oid = p.prolang
       WHERE t.tgrelid = to_regclass('flow_native_v1.invocation')
         AND t.tgname = 'protect_absolute_cutoff'
         AND t.tgfoid = to_regprocedure('flow_native_v1.protect_absolute_cutoff()')
         AND NOT t.tgisinternal
         AND (t.tgenabled = 'A' OR
              (t.tgenabled = 'O' AND current_setting('session_replication_role') <> 'replica'))
         AND l.lanname = 'plpgsql' AND p.prorettype = 'trigger'::regtype
         AND NOT p.prosecdef AND p.proconfig = ARRAY['search_path=pg_catalog']
         AND pg_get_triggerdef(t.oid, false) =
             'CREATE TRIGGER protect_absolute_cutoff BEFORE UPDATE OF deadline_at_ms ON flow_native_v1.invocation FOR EACH ROW WHEN ((old.deadline_at_ms IS DISTINCT FROM new.deadline_at_ms)) EXECUTE FUNCTION flow_native_v1.protect_absolute_cutoff()'
         AND btrim(p.prosrc, E'\n') = $body$BEGIN
    RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'absolute cutoff is immutable';
END;$body$)
