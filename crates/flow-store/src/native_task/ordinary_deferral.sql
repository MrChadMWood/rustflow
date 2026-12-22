-- The scalar checkpoint root that declared RetrySafe at plan
-- creation. Its declaration permits only re-entry from its committed
-- checkpoint after a lost continuation; a lost first segment stays held.
CREATE TABLE reentry_root (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run TEXT NOT NULL CHECK (run = 'local-preview-v1'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT;

CREATE TRIGGER reentry_root_scope BEFORE INSERT ON reentry_root
WHEN EXISTS (SELECT 1 FROM reentry_root)
  OR EXISTS (SELECT 1 FROM preview_object_plan)
  OR NOT EXISTS (
      SELECT 1 FROM invocation i
      WHERE (i.run, i.revision, i.task) = (NEW.run, NEW.revision, NEW.task)
        AND i.retry_safe = 1 AND i.epoch = 0 AND i.state = 'ready'
        AND i.retry_delay_ms IS NULL
        AND i.deadline_at_ms IS NULL AND i.predecessors = '[]'
  )
  OR EXISTS (
      SELECT 1 FROM invocation i
      WHERE i.run = NEW.run AND i.retry_safe = 1
        AND (i.revision, i.task) != (NEW.revision, NEW.task)
  )
BEGIN
    SELECT RAISE(ABORT, 're-entry root requires one fresh retry-safe root');
END;

CREATE TRIGGER reentry_root_no_update BEFORE UPDATE ON reentry_root
BEGIN
    SELECT RAISE(ABORT, 're-entry root is immutable');
END;

CREATE TRIGGER reentry_root_no_delete BEFORE DELETE ON reentry_root
BEGIN
    SELECT RAISE(ABORT, 're-entry root is immutable');
END;

CREATE TRIGGER reentry_root_stays_scalar BEFORE INSERT ON preview_object_plan
WHEN EXISTS (SELECT 1 FROM reentry_root)
BEGIN
    SELECT RAISE(ABORT, 're-entry root is scalar');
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
