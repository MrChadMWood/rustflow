CREATE TABLE placed_deferral_root (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1)
        REFERENCES preview_placement (singleton),
    run TEXT NOT NULL CHECK (run = 'local-preview-v1'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT;

CREATE TRIGGER placed_deferral_root_no_update BEFORE UPDATE ON placed_deferral_root
BEGIN
    SELECT RAISE(ABORT, 'placed deferral root is immutable');
END;

CREATE TRIGGER placed_deferral_root_no_delete BEFORE DELETE ON placed_deferral_root
BEGIN
    SELECT RAISE(ABORT, 'placed deferral root is immutable');
END;

CREATE TRIGGER placed_deferral_root_no_replace BEFORE INSERT ON placed_deferral_root
WHEN EXISTS (SELECT 1 FROM placed_deferral_root)
BEGIN
    SELECT RAISE(ABORT, 'placed deferral root is immutable');
END;

-- The unconfigured scalar checkpoint root that declared RetrySafe at plan
-- creation. Its declaration permits only re-entry from its committed
-- checkpoint after a lost continuation; a lost first segment stays held.
CREATE TABLE unplaced_reentry_root (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run TEXT NOT NULL CHECK (run = 'local-preview-v1'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT;

CREATE TRIGGER unplaced_reentry_root_scope BEFORE INSERT ON unplaced_reentry_root
WHEN EXISTS (SELECT 1 FROM unplaced_reentry_root)
  OR EXISTS (SELECT 1 FROM placed_deferral_root)
  OR EXISTS (SELECT 1 FROM preview_placement)
  OR EXISTS (SELECT 1 FROM preview_object_plan)
  OR NOT EXISTS (
      SELECT 1 FROM invocation i
      WHERE (i.run, i.revision, i.task) = (NEW.run, NEW.revision, NEW.task)
        AND i.retry_safe = 1 AND i.epoch = 0 AND i.state = 'ready'
        AND i.placement IS NULL AND i.retry_delay_ms IS NULL
        AND i.deadline_at_ms IS NULL AND i.predecessors = '[]'
  )
  OR EXISTS (
      SELECT 1 FROM invocation i
      WHERE i.run = NEW.run AND i.retry_safe = 1
        AND (i.revision, i.task) != (NEW.revision, NEW.task)
  )
BEGIN
    SELECT RAISE(ABORT, 'unplaced re-entry root requires one fresh unconfigured retry-safe root');
END;

CREATE TRIGGER unplaced_reentry_root_no_update BEFORE UPDATE ON unplaced_reentry_root
BEGIN
    SELECT RAISE(ABORT, 'unplaced re-entry root is immutable');
END;

CREATE TRIGGER unplaced_reentry_root_no_delete BEFORE DELETE ON unplaced_reentry_root
BEGIN
    SELECT RAISE(ABORT, 'unplaced re-entry root is immutable');
END;

CREATE TRIGGER unplaced_reentry_root_stays_unplaced BEFORE INSERT ON preview_placement
WHEN EXISTS (SELECT 1 FROM unplaced_reentry_root)
BEGIN
    SELECT RAISE(ABORT, 'unplaced re-entry root cannot be placed');
END;

CREATE TRIGGER unplaced_reentry_root_stays_scalar BEFORE INSERT ON preview_object_plan
WHEN EXISTS (SELECT 1 FROM unplaced_reentry_root)
BEGIN
    SELECT RAISE(ABORT, 'unplaced re-entry root is scalar');
END;

CREATE TABLE ordinary_deferral (
    run TEXT NOT NULL CHECK (run = 'local-preview-v1'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch = 1),
    deferred_at_ms INTEGER NOT NULL CHECK (deferred_at_ms > 0),
    delay_ms INTEGER NOT NULL CHECK (delay_ms BETWEEN 1 AND 60000),
    eligible_at_ms INTEGER NOT NULL CHECK (eligible_at_ms - deferred_at_ms = delay_ms),
    checkpoint BLOB NOT NULL CHECK (length(checkpoint) BETWEEN 2 AND 4096),
    checkpoint_digest TEXT NOT NULL CHECK (length(checkpoint_digest) = 71),
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task, epoch) REFERENCES attempt (run, revision, task, epoch)
) STRICT, WITHOUT ROWID;

CREATE INDEX attempt_deferred ON attempt (run, revision, task, epoch) WHERE state = 'deferred';

CREATE TABLE ordinary_deferral_input (
    attempt TEXT PRIMARY KEY NOT NULL REFERENCES attempt (id),
    pins BLOB NOT NULL CHECK (length(pins) BETWEEN 2 AND 65536)
) STRICT, WITHOUT ROWID;

CREATE TRIGGER ordinary_deferral_input_first_claim BEFORE INSERT ON ordinary_deferral_input
WHEN NOT EXISTS (
    SELECT 1 FROM attempt a JOIN placed_deferral_root r USING (run, revision, task)
    JOIN preview_object_plan p ON p.revision = a.revision
    WHERE a.id = NEW.attempt AND a.epoch = 1 AND a.state = 'dispatch'
      AND a.placement_revision IS NOT NULL AND a.dispatch_gate IS NULL
)
BEGIN
    SELECT RAISE(ABORT, 'checkpoint input requires the first placed object claim');
END;

CREATE TRIGGER ordinary_deferral_input_no_update BEFORE UPDATE ON ordinary_deferral_input
BEGIN
    SELECT RAISE(ABORT, 'checkpoint admission input is immutable');
END;

CREATE TRIGGER ordinary_deferral_input_no_delete BEFORE DELETE ON ordinary_deferral_input
BEGIN
    SELECT RAISE(ABORT, 'checkpoint admission input is immutable');
END;

CREATE TRIGGER ordinary_deferral_input_no_replace BEFORE INSERT ON ordinary_deferral_input
WHEN EXISTS (SELECT 1 FROM ordinary_deferral_input WHERE attempt = NEW.attempt)
BEGIN
    SELECT RAISE(ABORT, 'checkpoint admission input is immutable');
END;

CREATE TRIGGER ordinary_deferral_no_update BEFORE UPDATE ON ordinary_deferral
BEGIN
    SELECT RAISE(ABORT, 'ordinary deferral is immutable');
END;

CREATE TRIGGER ordinary_deferral_no_delete BEFORE DELETE ON ordinary_deferral
BEGIN
    SELECT RAISE(ABORT, 'ordinary deferral is immutable');
END;

CREATE TRIGGER ordinary_deferral_no_replace BEFORE INSERT ON ordinary_deferral
WHEN EXISTS (SELECT 1 FROM ordinary_deferral WHERE (run,revision,task) = (NEW.run,NEW.revision,NEW.task))
BEGIN
    SELECT RAISE(ABORT, 'ordinary deferral is immutable');
END;

CREATE TRIGGER ordinary_deferral_closed_attempt_update BEFORE UPDATE ON attempt
WHEN OLD.state = 'deferred'
BEGIN
    SELECT RAISE(ABORT, 'deferred writer is immutable');
END;

CREATE TRIGGER ordinary_deferral_closed_attempt_delete BEFORE DELETE ON attempt
WHEN OLD.state = 'deferred'
BEGIN
    SELECT RAISE(ABORT, 'deferred writer is immutable');
END;

CREATE TRIGGER ordinary_deferral_closed_attempt_replace BEFORE INSERT ON attempt
WHEN NEW.state = 'deferred'
  OR EXISTS (SELECT 1 FROM attempt WHERE id = NEW.id AND state = 'deferred')
  OR EXISTS (SELECT 1 FROM attempt WHERE (run,revision,task,epoch) = (NEW.run,NEW.revision,NEW.task,NEW.epoch)
        AND state = 'deferred')
BEGIN
    SELECT RAISE(ABORT, 'deferred writer is immutable');
END;

CREATE TRIGGER ordinary_deferral_mark_attempt BEFORE UPDATE OF state ON attempt
WHEN NEW.state = 'deferred'
  AND (OLD.state != 'dispatch' OR NOT EXISTS (
      SELECT 1 FROM ordinary_deferral
      WHERE (run,revision,task,epoch) = (OLD.run,OLD.revision,OLD.task,OLD.epoch)
  ) OR (NEW.placement_revision IS NOT NULL) != EXISTS (
      SELECT 1 FROM placed_deferral_root
      WHERE (run,revision,task) = (OLD.run,OLD.revision,OLD.task)
  ))
BEGIN
    SELECT RAISE(ABORT, 'deferred writer requires its checkpoint record');
END;

CREATE TRIGGER ordinary_deferral_extra_epoch BEFORE UPDATE OF epoch ON invocation
WHEN NEW.retry_max IS NOT NULL AND NEW.epoch > NEW.retry_max + 1
     AND NOT EXISTS (
         SELECT 1 FROM ordinary_deferral d JOIN attempt a USING (run,revision,task,epoch)
         WHERE (d.run,d.revision,d.task,d.epoch) = (NEW.run,NEW.revision,NEW.task,1)
           AND a.state = 'deferred'
     )
BEGIN
    SELECT RAISE(ABORT, 'no deferred attempt for extra epoch');
END;
