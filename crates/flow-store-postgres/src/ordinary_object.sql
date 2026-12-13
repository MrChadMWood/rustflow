CREATE TABLE flow_native_v1.preview_object_plan (
    singleton boolean PRIMARY KEY CHECK (singleton)
        REFERENCES flow_native_v1.deployment (singleton),
    revision text COLLATE "C" NOT NULL CHECK (revision ~ '^sha256:[0-9a-f]{64}$'),
    digest text COLLATE "C" NOT NULL CHECK (digest ~ '^sha256:[0-9a-f]{64}$'),
    plan bytea NOT NULL CHECK (octet_length(plan) BETWEEN 1 AND 65536)
);

CREATE FUNCTION flow_native_v1.protect_object_plan() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'object plan is immutable';
END;
$$;
CREATE TRIGGER protect_object_plan BEFORE UPDATE OR DELETE OR TRUNCATE
ON flow_native_v1.preview_object_plan FOR EACH STATEMENT
EXECUTE FUNCTION flow_native_v1.protect_object_plan();

CREATE FUNCTION flow_native_v1.protect_absolute_cutoff() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'absolute cutoff is immutable';
END;
$$;
CREATE TRIGGER protect_absolute_cutoff BEFORE UPDATE OF deadline_at_ms
ON flow_native_v1.invocation FOR EACH ROW
WHEN (OLD.deadline_at_ms IS DISTINCT FROM NEW.deadline_at_ms)
EXECUTE FUNCTION flow_native_v1.protect_absolute_cutoff();

-- All native invocation writers take a RowExclusive lock, including those
-- not using the ordinary preview submission helpers. The installer holds
-- ShareRowExclusive across its second emptiness check and insertion of the
-- plan. This VOLATILE trigger reads a fresh snapshot after any lock wait.
CREATE FUNCTION flow_native_v1.close_object_graph() RETURNS trigger
LANGUAGE plpgsql VOLATILE SET search_path TO pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM flow_native_v1.preview_object_plan) THEN
        RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'object graph is closed';
    END IF;
    IF EXISTS (SELECT 1 FROM flow_native_v1.preview_all_done) THEN
        RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'ordinary control graph is closed';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER close_object_graph_shared_ordered_v1 BEFORE INSERT ON flow_native_v1.invocation
FOR EACH STATEMENT EXECUTE FUNCTION flow_native_v1.close_object_graph();
