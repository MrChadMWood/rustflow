-- One audited completion of a held ordinary once-only invocation without
-- executing it again. A NULL replacement_commit is an operator-confirmed
-- result. Otherwise the original adopts the exact accepted result of the
-- deliberate replacement recorded for its hold. The generation orders the
-- decision; it is neither a reservation nor a fence.
CREATE TABLE once_reconciliation (
    hold_generation INTEGER PRIMARY KEY REFERENCES write_reservation (generation),
    resolution_generation INTEGER NOT NULL UNIQUE CHECK (resolution_generation > hold_generation),
    commit_id TEXT NOT NULL UNIQUE REFERENCES accepted (commit_id),
    authority TEXT NOT NULL REFERENCES deployment_history (incarnation),
    actor TEXT NOT NULL CHECK (length(actor) BETWEEN 1 AND 128 AND actor NOT GLOB '*[^a-zA-Z0-9_.:-]*'),
    reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 128 AND reason NOT GLOB '*[^a-zA-Z0-9_.:-]*'),
    hold_reason TEXT NOT NULL CHECK (hold_reason IN ('unresolved', 'cancelled')),
    replacement_commit TEXT UNIQUE REFERENCES accepted (commit_id)
        CHECK (replacement_commit IS NULL OR replacement_commit <> commit_id),
    audit_digest TEXT NOT NULL CHECK (length(audit_digest) = 71)
) STRICT;

-- The derived deliberate replacement of a cancelled run's once task is
-- fenced like the run's own tasks.
CREATE TRIGGER once_replacement_run_cancellation_fence BEFORE UPDATE OF state ON invocation
WHEN NEW.run = 'local-preview-repeat-v1' AND NEW.state IN ('ready', 'claimed')
    AND NEW.state IS NOT OLD.state
    AND EXISTS (SELECT 1 FROM preview_run_cancellation c
                WHERE (c.run, c.revision) = ('local-preview-v1', NEW.revision))
BEGIN
    SELECT RAISE(ABORT, 'run cancellation requested');
END;
