-- Fresh Linux unit-test format 77. The accepted row is the only canonical
-- bundle/attempt record; the trigger tables are the only delivery queue.
CREATE TABLE sensor_acceptance (
    trigger_key TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    commit_id TEXT NOT NULL UNIQUE REFERENCES accepted (commit_id),
    input_digest TEXT NOT NULL CHECK (length(input_digest) = 71),
    evaluation_digest TEXT NOT NULL CHECK (length(evaluation_digest) = 71),
    PRIMARY KEY (trigger_key, evaluation_id),
    FOREIGN KEY (trigger_key, evaluation_id) REFERENCES trigger_evaluation (trigger_key, evaluation_id)
) STRICT, WITHOUT ROWID;

CREATE TRIGGER sensor_acceptance_no_update BEFORE UPDATE ON sensor_acceptance
BEGIN
    SELECT RAISE(ABORT, 'native sensor acceptance is immutable');
END;

CREATE TRIGGER sensor_acceptance_no_delete BEFORE DELETE ON sensor_acceptance
BEGIN
    SELECT RAISE(ABORT, 'native sensor acceptance is immutable');
END;
