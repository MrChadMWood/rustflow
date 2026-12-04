-- Fresh format 75 only. This is durable structure, not launcher authentication.
DROP TRIGGER mapped_acceptance_refused;
DROP TRIGGER mapped_reservation_no_update;

CREATE TRIGGER mapped_acceptance_insert BEFORE INSERT ON accepted
WHEN (NEW.run GLOB 'mapped-run-v1:*' AND NOT (
    NEW.epoch = 1 AND NEW.succeeded = 1 AND NEW.bundled = 1
    AND NEW.captured = 0 AND NEW.named_bundle = 0 AND NEW.named_input IS NULL
    AND NEW.consumption IS NULL AND NEW.reconciled = 0 AND NEW.cutoff_accepted_at_ms IS NULL
    AND EXISTS (
        SELECT 1 FROM mapped_admission m JOIN invocation i USING (run,revision,task)
        JOIN attempt a USING (run,revision,task,epoch)
        JOIN write_reservation r USING (run,revision,task,epoch)
        JOIN deployment d ON d.singleton = 1 AND d.active = 1
            AND (d.namespace,d.incarnation) = (m.namespace,m.incarnation)
        WHERE (m.run,m.revision,m.task,i.epoch) = (NEW.run,NEW.revision,NEW.task,NEW.epoch)
            AND a.deployment = m.incarnation AND i.state = 'claimed'
            AND a.state = 'dispatch' AND r.released = 0
    )
)) OR EXISTS (
    SELECT 1 FROM accepted b WHERE b.run GLOB 'mapped-run-v1:*'
        AND (b.commit_id = NEW.commit_id OR b.run = NEW.run)
)
BEGIN SELECT RAISE(ABORT, 'invalid mapped acceptance'); END;

CREATE TRIGGER mapped_acceptance_no_update BEFORE UPDATE ON accepted
WHEN OLD.run GLOB 'mapped-run-v1:*' OR NEW.run GLOB 'mapped-run-v1:*'
    OR EXISTS (SELECT 1 FROM accepted b WHERE b.commit_id = NEW.commit_id AND b.run GLOB 'mapped-run-v1:*')
BEGIN SELECT RAISE(ABORT, 'mapped acceptance is immutable'); END;

CREATE TRIGGER mapped_acceptance_no_delete BEFORE DELETE ON accepted
WHEN OLD.run GLOB 'mapped-run-v1:*'
BEGIN SELECT RAISE(ABORT, 'mapped acceptance is immutable'); END;

CREATE TRIGGER mapped_reservation_acceptance BEFORE UPDATE ON write_reservation
WHEN (OLD.run GLOB 'mapped-run-v1:*' OR NEW.run GLOB 'mapped-run-v1:*'
    OR EXISTS (SELECT 1 FROM write_reservation r
               WHERE r.generation = NEW.generation AND r.run GLOB 'mapped-run-v1:*'))
AND NOT (
    OLD.run GLOB 'mapped-run-v1:*'
    AND NEW.run IS OLD.run AND NEW.revision IS OLD.revision AND NEW.task IS OLD.task
    AND NEW.epoch IS OLD.epoch AND NEW.generation IS OLD.generation
    AND OLD.released = 0 AND NEW.released = 1
    AND EXISTS (
        SELECT 1 FROM accepted b JOIN invocation i USING (run,revision,task,epoch)
        JOIN attempt a USING (run,revision,task,epoch)
        WHERE (b.run,b.revision,b.task,b.epoch) = (OLD.run,OLD.revision,OLD.task,OLD.epoch)
            AND b.succeeded = 1 AND i.state = 'claimed' AND a.state = 'dispatch'
    )
)
BEGIN SELECT RAISE(ABORT, 'mapped reservation releases only with acceptance'); END;
