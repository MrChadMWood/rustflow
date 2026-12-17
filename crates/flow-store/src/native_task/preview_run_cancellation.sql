-- One durable run-wide cancellation intent for the ordinary local preview.
-- The same transaction applies the per-task native decision to every task;
-- the intent never relabels an accepted or dispatched task as cancelled.
CREATE TABLE preview_run_cancellation (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run TEXT NOT NULL CHECK (run = 'local-preview-v1'),
    revision TEXT NOT NULL,
    requested_at_ms INTEGER NOT NULL CHECK (requested_at_ms > 0)
) STRICT;

CREATE TRIGGER preview_run_cancellation_no_update BEFORE UPDATE ON preview_run_cancellation
BEGIN
    SELECT RAISE(ABORT, 'run cancellation intent is immutable');
END;

CREATE TRIGGER preview_run_cancellation_no_delete BEFORE DELETE ON preview_run_cancellation
BEGIN
    SELECT RAISE(ABORT, 'run cancellation intent is immutable');
END;

-- After the intent, no task of the cancelled run may become runnable again.
CREATE TRIGGER preview_run_cancellation_fence BEFORE UPDATE OF state ON invocation
WHEN NEW.state IN ('ready', 'claimed') AND NEW.state IS NOT OLD.state
    AND EXISTS (SELECT 1 FROM preview_run_cancellation c
                WHERE (c.run, c.revision) = (NEW.run, NEW.revision))
BEGIN
    SELECT RAISE(ABORT, 'run cancellation requested');
END;
