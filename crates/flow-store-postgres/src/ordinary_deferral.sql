CREATE TABLE flow_native_v1.ordinary_deferral (
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    attempt text COLLATE "C" NOT NULL,
    deferred_at_ms bigint NOT NULL,
    delay_ms integer NOT NULL,
    eligible_at_ms bigint NOT NULL,
    checkpoint bytea NOT NULL,
    digest text COLLATE "C" NOT NULL,
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task, attempt) REFERENCES flow_native_v1.attempt (run, revision, task, id),
    CONSTRAINT ordinary_deferral_v1 CHECK (
        deferred_at_ms > 0 AND delay_ms BETWEEN 1 AND 60000
        AND eligible_at_ms - delay_ms = deferred_at_ms
        AND octet_length(checkpoint) BETWEEN 2 AND 2048
        AND digest ~ '^sha256:[0-9a-f]{64}$'
    )
);

CREATE FUNCTION flow_native_v1.protect_ordinary_deferral() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'cooperative deferral evidence is immutable';
END;
$$;
CREATE TRIGGER protect_checkpoint_bytes BEFORE UPDATE OR DELETE OR TRUNCATE
ON flow_native_v1.ordinary_deferral FOR EACH STATEMENT
EXECUTE FUNCTION flow_native_v1.protect_ordinary_deferral();
CREATE TRIGGER protect_ended_deferral BEFORE UPDATE OR DELETE
ON flow_native_v1.attempt FOR EACH ROW WHEN (OLD.state = 'deferred')
EXECUTE FUNCTION flow_native_v1.protect_ordinary_deferral();
CREATE TRIGGER protect_checkpoint_root BEFORE UPDATE ON flow_native_v1.invocation
FOR EACH ROW WHEN (OLD.checkpoint_v1 IS DISTINCT FROM NEW.checkpoint_v1)
EXECUTE FUNCTION flow_native_v1.protect_ordinary_deferral();
