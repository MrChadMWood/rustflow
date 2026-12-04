-- Format 74 installation only. No existing store runs this DDL.
DROP TRIGGER mapped_invocation_no_update;
DROP TRIGGER mapped_attempt_refused;

CREATE TRIGGER mapped_invocation_insert BEFORE INSERT ON invocation
WHEN NEW.run GLOB 'mapped-run-v1:*' AND (NEW.state != 'ready' OR NEW.epoch != 0)
BEGIN SELECT RAISE(ABORT, 'mapped invocation must enter ready at epoch zero'); END;

CREATE TRIGGER mapped_admission_bound BEFORE INSERT ON mapped_admission
WHEN NOT EXISTS (
    SELECT 1 FROM invocation i JOIN declared_write s USING (run,revision,task)
    WHERE (i.run,i.revision,i.task) = (NEW.run,NEW.revision,NEW.task)
        AND i.epoch = 0 AND i.state = 'ready'
)
BEGIN SELECT RAISE(ABORT, 'mapped binding requires a ready declared invocation'); END;

CREATE TRIGGER mapped_invocation_lifecycle BEFORE UPDATE ON invocation
WHEN (OLD.run GLOB 'mapped-run-v1:*' OR NEW.run GLOB 'mapped-run-v1:*') AND NOT (
    NEW.run IS OLD.run AND NEW.revision IS OLD.revision AND NEW.task IS OLD.task
    AND NEW.definition IS OLD.definition AND NEW.inputs IS OLD.inputs
    AND NEW.output_contract IS OLD.output_contract
    -- The mapped invocation CHECK fixes the other pins to single values.
    AND EXISTS (
        SELECT 1 FROM attempt a
        WHERE (a.run,a.revision,a.task,a.epoch) = (OLD.run,OLD.revision,OLD.task,1)
        AND ((OLD.epoch = 0 AND OLD.state = 'ready' AND NEW.epoch = 1
              AND NEW.state = 'claimed' AND a.state = 'dispatch')
          OR (OLD.epoch = 1 AND OLD.state = 'claimed' AND NEW.epoch = 1
              AND NEW.state = 'held' AND a.state = 'held'))
    )
)
BEGIN SELECT RAISE(ABORT, 'invalid mapped invocation transition'); END;

CREATE TRIGGER mapped_invocation_no_delete BEFORE DELETE ON invocation
WHEN OLD.run GLOB 'mapped-run-v1:*'
BEGIN SELECT RAISE(ABORT, 'mapped invocation is immutable'); END;

CREATE TRIGGER mapped_declaration_insert BEFORE INSERT ON declared_write
WHEN NEW.run GLOB 'mapped-run-v1:*' AND (
    NEW.kind != 'resource'
    OR EXISTS (SELECT 1 FROM declared_write WHERE run = NEW.run)
    OR EXISTS (SELECT 1 FROM mapped_admission WHERE run = NEW.run)
)
BEGIN SELECT RAISE(ABORT, 'mapped declaration is immutable'); END;

CREATE TRIGGER mapped_declaration_no_update BEFORE UPDATE ON declared_write
WHEN OLD.run GLOB 'mapped-run-v1:*' OR NEW.run GLOB 'mapped-run-v1:*'
BEGIN SELECT RAISE(ABORT, 'mapped declaration is immutable'); END;

CREATE TRIGGER mapped_declaration_no_delete BEFORE DELETE ON declared_write
WHEN OLD.run GLOB 'mapped-run-v1:*'
BEGIN SELECT RAISE(ABORT, 'mapped declaration is immutable'); END;

CREATE TRIGGER mapped_attempt_first BEFORE INSERT ON attempt
WHEN (NEW.run GLOB 'mapped-run-v1:*' AND NOT EXISTS (
    SELECT 1 FROM mapped_admission m JOIN invocation i USING (run,revision,task)
    JOIN deployment d ON d.singleton = 1 AND d.active = 1
        AND (m.namespace,m.incarnation) = (d.namespace,d.incarnation)
    JOIN worker w ON w.incarnation = NEW.worker AND w.deployment = m.incarnation
    JOIN declared_write s USING (run,revision,task)
    WHERE (m.run,m.revision,m.task,m.incarnation) =
          (NEW.run,NEW.revision,NEW.task,NEW.deployment)
        AND i.epoch = 0 AND i.state = 'ready'
        AND i.origin_required = 1 AND i.executable_origin IS NULL
        AND NEW.epoch = 1 AND NEW.state = 'dispatch' AND NEW.deadline > 0
        AND NEW.dispatch_gate IS NULL AND NEW.placement_revision IS NULL AND NEW.named_input IS NULL
        AND NOT EXISTS (SELECT 1 FROM attempt a WHERE a.run = m.run)
)) OR EXISTS (SELECT 1 FROM attempt a WHERE a.id = NEW.id AND a.run GLOB 'mapped-run-v1:*')
BEGIN SELECT RAISE(ABORT, 'invalid mapped first attempt'); END;

CREATE TRIGGER mapped_attempt_lifecycle BEFORE UPDATE ON attempt
WHEN (OLD.run GLOB 'mapped-run-v1:*' OR NEW.run GLOB 'mapped-run-v1:*'
    OR EXISTS (SELECT 1 FROM attempt a WHERE a.id = NEW.id AND a.run GLOB 'mapped-run-v1:*'))
AND NOT (
    OLD.run GLOB 'mapped-run-v1:*'
    AND NEW.run IS OLD.run AND NEW.revision IS OLD.revision AND NEW.task IS OLD.task
    AND NEW.epoch IS OLD.epoch AND NEW.id IS OLD.id
    AND NEW.deployment IS OLD.deployment AND NEW.worker IS OLD.worker
    AND NEW.placement_revision IS OLD.placement_revision AND NEW.dispatch_gate IS OLD.dispatch_gate
    AND NEW.named_input IS OLD.named_input
    AND OLD.state = 'dispatch'
    AND (NEW.state = 'dispatch' OR (NEW.state = 'held' AND NEW.deadline IS OLD.deadline))
)
BEGIN SELECT RAISE(ABORT, 'invalid mapped attempt transition'); END;

CREATE TRIGGER mapped_attempt_no_delete BEFORE DELETE ON attempt
WHEN OLD.run GLOB 'mapped-run-v1:*'
BEGIN SELECT RAISE(ABORT, 'mapped attempt is immutable'); END;

CREATE TRIGGER mapped_reservation_insert BEFORE INSERT ON write_reservation
WHEN (NEW.run GLOB 'mapped-run-v1:*' AND (
    NEW.released != 0 OR NEW.epoch != 1
    OR NEW.generation IS NOT (SELECT highwater FROM write_generation WHERE singleton = 1)
    OR EXISTS (SELECT 1 FROM write_reservation WHERE run = NEW.run)
    OR NOT EXISTS (SELECT 1 FROM invocation i JOIN attempt a USING (run,revision,task,epoch)
        WHERE (i.run,i.revision,i.task,i.epoch) = (NEW.run,NEW.revision,NEW.task,1)
            AND i.state = 'claimed' AND a.state = 'dispatch')
)) OR EXISTS (SELECT 1 FROM write_reservation r
              WHERE r.generation = NEW.generation AND r.run GLOB 'mapped-run-v1:*')
BEGIN SELECT RAISE(ABORT, 'invalid mapped reservation'); END;

CREATE TRIGGER mapped_reservation_no_update BEFORE UPDATE ON write_reservation
WHEN OLD.run GLOB 'mapped-run-v1:*' OR NEW.run GLOB 'mapped-run-v1:*'
    OR EXISTS (SELECT 1 FROM write_reservation r
               WHERE r.generation = NEW.generation AND r.run GLOB 'mapped-run-v1:*')
BEGIN SELECT RAISE(ABORT, 'mapped reservation cannot be changed or released'); END;

CREATE TRIGGER mapped_reservation_no_delete BEFORE DELETE ON write_reservation
WHEN OLD.run GLOB 'mapped-run-v1:*'
BEGIN SELECT RAISE(ABORT, 'mapped reservation is immutable'); END;

CREATE TRIGGER mapped_acceptance_refused BEFORE INSERT ON accepted
WHEN NEW.run GLOB 'mapped-run-v1:*'
BEGIN SELECT RAISE(ABORT, 'mapped attempt has no acceptance authority'); END;
