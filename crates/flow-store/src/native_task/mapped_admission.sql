-- Separate exact binding. Neither a trigger request, nor a runnable queue.
CREATE TABLE mapped_admission (
    operation TEXT PRIMARY KEY CHECK (length(operation) BETWEEN 1 AND 128
        AND operation NOT GLOB '*[^a-zA-Z0-9_.:-]*'),
    namespace TEXT NOT NULL,
    incarnation TEXT NOT NULL REFERENCES deployment_history (incarnation),
    run TEXT NOT NULL UNIQUE CHECK (run GLOB 'mapped-run-v1:*'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    checked_input BLOB NOT NULL CHECK (length(checked_input) BETWEEN 1 AND 16384),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE TRIGGER mapped_admission_insert BEFORE INSERT ON mapped_admission
WHEN EXISTS (SELECT 1 FROM mapped_admission WHERE operation = NEW.operation OR run = NEW.run)
    OR NOT EXISTS (SELECT 1 FROM deployment WHERE singleton = 1 AND active = 1
                   AND namespace = NEW.namespace AND incarnation = NEW.incarnation)
BEGIN
    SELECT RAISE(ABORT, 'mapped admission must be new and deployment fenced');
END;

CREATE TRIGGER mapped_admission_no_update BEFORE UPDATE ON mapped_admission
BEGIN
    SELECT RAISE(ABORT, 'mapped admission is immutable');
END;

CREATE TRIGGER mapped_admission_no_delete BEFORE DELETE ON mapped_admission
BEGIN
    SELECT RAISE(ABORT, 'mapped admission is immutable');
END;

CREATE TRIGGER mapped_invocation_no_update BEFORE UPDATE ON invocation
WHEN OLD.run GLOB 'mapped-run-v1:*' OR NEW.run GLOB 'mapped-run-v1:*'
BEGIN
    SELECT RAISE(ABORT, 'mapped invocation is immutable');
END;

CREATE TRIGGER mapped_invocation_no_replace BEFORE INSERT ON invocation
WHEN NEW.run GLOB 'mapped-run-v1:*' AND EXISTS (SELECT 1 FROM invocation WHERE run = NEW.run)
BEGIN
    SELECT RAISE(ABORT, 'mapped invocation is immutable');
END;

CREATE TRIGGER mapped_attempt_refused BEFORE INSERT ON attempt
WHEN NEW.run GLOB 'mapped-run-v1:*'
BEGIN
    SELECT RAISE(ABORT, 'mapped admission does not permit dispatch');
END;
