-- Only a fresh configured preview transaction can install a placed named root.
CREATE TRIGGER placed_named_root_install BEFORE INSERT ON invocation
WHEN NEW.named_only = 1 AND NEW.placement IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM preview_placement WHERE graph_revision = NEW.revision
    AND task_count IN (2, 3)
    AND (SELECT max(revision) FROM placement_policy) = first_policy
    AND NOT EXISTS (SELECT 1 FROM invocation)
)
BEGIN
    SELECT RAISE(ABORT, 'placed named root requires fresh installed policy');
END;

CREATE TRIGGER named_graph_placement_immutable BEFORE UPDATE OF placement ON invocation
WHEN OLD.placement IS NOT NEW.placement AND (
    OLD.named_only = 1 OR EXISTS (
        SELECT 1 FROM invocation WHERE run = OLD.run AND revision = OLD.revision AND named_only = 1
    )
)
BEGIN
    SELECT RAISE(ABORT, 'named placement is immutable');
END;
