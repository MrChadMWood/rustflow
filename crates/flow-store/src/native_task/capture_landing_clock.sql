-- Stock native SQLite only. Empty captures have no landing to timestamp.
CREATE TABLE capture_landing_clock (
    commit_id TEXT PRIMARY KEY REFERENCES accepted (commit_id),
    accepted_ms INTEGER NOT NULL CHECK (accepted_ms > 0)
) STRICT, WITHOUT ROWID;

CREATE TRIGGER capture_landing_clock_insert BEFORE INSERT ON capture_landing_clock
WHEN NOT EXISTS (
    SELECT 1 FROM source_capture WHERE commit_id = NEW.commit_id AND batch_digest IS NOT NULL
) OR EXISTS (
    SELECT 1 FROM capture_landing_clock WHERE commit_id = NEW.commit_id
)
BEGIN
    SELECT RAISE(ABORT, 'capture clock requires a new materialized capture');
END;

CREATE TRIGGER capture_landing_clock_update BEFORE UPDATE ON capture_landing_clock
BEGIN
    SELECT RAISE(ABORT, 'capture clock is immutable');
END;

CREATE TRIGGER capture_landing_clock_delete BEFORE DELETE ON capture_landing_clock
BEGIN
    SELECT RAISE(ABORT, 'capture clock is immutable');
END;
