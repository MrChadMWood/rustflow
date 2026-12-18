-- Lifecycle instants for the read model. Every value except the worker
-- report is written by these triggers inside the transaction of the
-- transition it records, from the database clock in integer milliseconds.
CREATE TABLE flow_native_v1.invocation_lifecycle (
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    submitted_at_ms bigint NOT NULL,
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation,
    CONSTRAINT invocation_lifecycle_v1 CHECK (submitted_at_ms > 0)
);

CREATE TABLE flow_native_v1.attempt_lifecycle (
    attempt text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.attempt (id),
    -- Latest recorded condition for this claim: submission, the end of the
    -- previous attempt or its retry eligibility, and the end of each
    -- predecessor's accepted attempt; never later than the claim.
    ready_at_ms bigint NOT NULL,
    claimed_at_ms bigint NOT NULL,
    renewals bigint NOT NULL DEFAULT 0,
    last_renewed_at_ms bigint,
    -- First transition out of live dispatch and the attempt state it entered.
    ended_at_ms bigint,
    ended_as text COLLATE "C",
    -- Worker-reported facts (worker clock), applied once after the end.
    reported boolean NOT NULL DEFAULT false,
    worker_started_at_ms bigint,
    worker_finished_at_ms bigint,
    cpu_ms bigint,
    peak_rss_bytes bigint,
    failure_message text COLLATE "C",
    CONSTRAINT attempt_lifecycle_v1 CHECK (
        ready_at_ms > 0 AND claimed_at_ms >= ready_at_ms AND renewals >= 0
        AND (last_renewed_at_ms IS NULL) = (renewals = 0)
        AND (ended_at_ms IS NULL) = (ended_as IS NULL)
        AND (ended_as IS NULL OR ended_as IN ('expired', 'held', 'complete', 'retry_scheduled', 'deferred'))
        AND (NOT reported OR ended_at_ms IS NOT NULL)
        AND (reported OR (worker_started_at_ms IS NULL AND worker_finished_at_ms IS NULL
            AND cpu_ms IS NULL AND peak_rss_bytes IS NULL AND failure_message IS NULL))
        AND (worker_started_at_ms IS NULL OR worker_started_at_ms > 0)
        AND (worker_finished_at_ms IS NULL OR worker_finished_at_ms >= worker_started_at_ms)
        AND (cpu_ms IS NULL OR cpu_ms >= 0)
        AND (peak_rss_bytes IS NULL OR peak_rss_bytes >= 0)
        AND (failure_message IS NULL OR octet_length(failure_message) BETWEEN 1 AND 1024)
    )
);

CREATE FUNCTION flow_native_v1.record_invocation_submitted() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    INSERT INTO flow_native_v1.invocation_lifecycle (run, revision, task, submitted_at_ms)
    VALUES (NEW.run, NEW.revision, NEW.task, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint);
    RETURN NULL;
END;
$$;
CREATE TRIGGER record_invocation_submitted AFTER INSERT ON flow_native_v1.invocation
FOR EACH ROW EXECUTE FUNCTION flow_native_v1.record_invocation_submitted();
ALTER TABLE flow_native_v1.invocation ENABLE ALWAYS TRIGGER record_invocation_submitted;

CREATE FUNCTION flow_native_v1.record_attempt_claimed() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
DECLARE
    at bigint := floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint;
    ready bigint;
BEGIN
    SELECT greatest(
        (SELECT l.submitted_at_ms FROM flow_native_v1.invocation_lifecycle l
            WHERE (l.run, l.revision, l.task) = (NEW.run, NEW.revision, NEW.task)),
        (SELECT greatest(l.ended_at_ms, p.retry_eligible_ms) FROM flow_native_v1.attempt p
            LEFT JOIN flow_native_v1.attempt_lifecycle l ON l.attempt = p.id
            WHERE (p.run, p.revision, p.task, p.epoch) = (NEW.run, NEW.revision, NEW.task, NEW.epoch - 1)),
        (SELECT max(l.ended_at_ms) FROM flow_native_v1.invocation i
            CROSS JOIN LATERAL unnest(i.predecessors) AS p(task)
            JOIN flow_native_v1.acceptance a ON (a.run, a.revision, a.task) = (i.run, i.revision, p.task)
            JOIN flow_native_v1.attempt_lifecycle l ON l.attempt = a.attempt
            WHERE (i.run, i.revision, i.task) = (NEW.run, NEW.revision, NEW.task)),
        1) INTO ready;
    INSERT INTO flow_native_v1.attempt_lifecycle (attempt, ready_at_ms, claimed_at_ms)
    VALUES (NEW.id, least(ready, at), at);
    RETURN NULL;
END;
$$;
CREATE TRIGGER record_attempt_claimed AFTER INSERT ON flow_native_v1.attempt
FOR EACH ROW EXECUTE FUNCTION flow_native_v1.record_attempt_claimed();
ALTER TABLE flow_native_v1.attempt ENABLE ALWAYS TRIGGER record_attempt_claimed;

CREATE FUNCTION flow_native_v1.record_attempt_renewed() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    UPDATE flow_native_v1.attempt_lifecycle SET renewals = renewals + 1,
        last_renewed_at_ms = floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
    WHERE attempt = NEW.id;
    RETURN NULL;
END;
$$;
CREATE TRIGGER record_attempt_renewed AFTER UPDATE ON flow_native_v1.attempt
FOR EACH ROW WHEN (OLD.state = 'active' AND NEW.state = 'active' AND NEW.deadline_ms > OLD.deadline_ms)
EXECUTE FUNCTION flow_native_v1.record_attempt_renewed();
ALTER TABLE flow_native_v1.attempt ENABLE ALWAYS TRIGGER record_attempt_renewed;

CREATE FUNCTION flow_native_v1.record_attempt_ended() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    UPDATE flow_native_v1.attempt_lifecycle
    SET ended_at_ms = floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, ended_as = NEW.state
    WHERE attempt = NEW.id AND ended_at_ms IS NULL;
    RETURN NULL;
END;
$$;
CREATE TRIGGER record_attempt_ended AFTER UPDATE ON flow_native_v1.attempt
FOR EACH ROW WHEN (OLD.state = 'active' AND NEW.state <> 'active')
EXECUTE FUNCTION flow_native_v1.record_attempt_ended();
ALTER TABLE flow_native_v1.attempt ENABLE ALWAYS TRIGGER record_attempt_ended;
