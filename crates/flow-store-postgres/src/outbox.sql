-- One logical sink. Keep acknowledgement state separate from immutable receipts.
CREATE TABLE flow_native_v1.outcome_outbox (
    commit_id text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.acceptance (commit_id),
    pending boolean NOT NULL DEFAULT true
);

CREATE INDEX outcome_pending ON flow_native_v1.outcome_outbox (commit_id) WHERE pending;

CREATE FUNCTION flow_native_v1.enqueue_outcome() RETURNS trigger
    LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    INSERT INTO flow_native_v1.outcome_outbox (commit_id) VALUES (NEW.commit_id);
    RETURN NULL;
END;
$$;

CREATE TRIGGER accepted_outbox AFTER INSERT ON flow_native_v1.acceptance
    FOR EACH ROW EXECUTE FUNCTION flow_native_v1.enqueue_outcome();
