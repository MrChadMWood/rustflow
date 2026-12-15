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
