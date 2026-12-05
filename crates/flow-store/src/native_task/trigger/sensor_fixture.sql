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

-- An original gated root's admission evidence, not a dispatch or receipt grant.
CREATE TABLE sensor_root_check (
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    contract TEXT NOT NULL,
    subject_commit TEXT NOT NULL REFERENCES accepted (commit_id),
    materialization TEXT NOT NULL,
    result_id TEXT NOT NULL,
    evaluation_commit TEXT NOT NULL REFERENCES accepted (commit_id),
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE TRIGGER sensor_root_check_no_update BEFORE UPDATE ON sensor_root_check
BEGIN
    SELECT RAISE(ABORT, 'native sensor root check is immutable');
END;

CREATE TRIGGER sensor_root_check_no_delete BEFORE DELETE ON sensor_root_check
BEGIN
    SELECT RAISE(ABORT, 'native sensor root check is immutable');
END;
