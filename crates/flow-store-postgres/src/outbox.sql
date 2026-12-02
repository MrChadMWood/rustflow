CREATE TABLE flow_native_v1.history_batch (
    id text COLLATE "C" PRIMARY KEY,
    incarnation text NOT NULL REFERENCES flow_native_v1.deployment_incarnation (id),
    manifest_hash text,
    manifest_size bigint,
    CHECK ((manifest_hash IS NULL) = (manifest_size IS NULL)),
    CHECK (manifest_size BETWEEN 1 AND 65536)
);

CREATE UNIQUE INDEX history_open ON flow_native_v1.history_batch ((1)) WHERE manifest_hash IS NULL;

-- Delivery and history acknowledgements are independent sinks.
CREATE TABLE flow_native_v1.outcome_outbox (
    commit_id text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.acceptance (commit_id),
    pending boolean NOT NULL DEFAULT true,
    history_batch text COLLATE "C" REFERENCES flow_native_v1.history_batch (id)
);

CREATE INDEX outcome_pending ON flow_native_v1.outcome_outbox (commit_id) WHERE pending;
CREATE INDEX history_pending ON flow_native_v1.outcome_outbox (commit_id) WHERE history_batch IS NULL;
CREATE INDEX history_members ON flow_native_v1.outcome_outbox (history_batch, commit_id) WHERE history_batch IS NOT NULL;

CREATE FUNCTION flow_native_v1.enqueue_outcome() RETURNS trigger
    LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    INSERT INTO flow_native_v1.outcome_outbox (commit_id) VALUES (NEW.commit_id);
    RETURN NULL;
END;
$$;

CREATE TRIGGER accepted_outbox AFTER INSERT ON flow_native_v1.acceptance
    FOR EACH ROW EXECUTE FUNCTION flow_native_v1.enqueue_outcome();
