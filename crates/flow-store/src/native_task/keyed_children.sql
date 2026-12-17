-- Installed with the first keyed producer in a fresh stock workspace.
CREATE TABLE keyed_child_declaration (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    digest TEXT NOT NULL CHECK (length(digest) = 71),
    declaration BLOB NOT NULL CHECK (length(declaration) BETWEEN 1 AND 16384)
) STRICT;

CREATE TABLE keyed_child_binding (
    run TEXT NOT NULL CHECK (run = 'local-preview-v1'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    key TEXT NOT NULL CHECK (length(CAST(key AS BLOB)) <= 256),
    row TEXT NOT NULL CHECK (length(CAST(row AS BLOB)) BETWEEN 1 AND 1048576),
    inputs TEXT NOT NULL CHECK (length(inputs) = 71),
    seal INTEGER NOT NULL DEFAULT 1 CHECK (seal = 1) REFERENCES keyed_child_seal (singleton)
        DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (run, revision, task),
    UNIQUE (key),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
        DEFERRABLE INITIALLY DEFERRED
) STRICT, WITHOUT ROWID;

CREATE TABLE keyed_child_seal (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    commit_id TEXT NOT NULL REFERENCES accepted (commit_id),
    digest TEXT NOT NULL CHECK (length(digest) = 71),
    child_count INTEGER NOT NULL CHECK (child_count BETWEEN 0 AND 63)
) STRICT;

CREATE TRIGGER keyed_child_declaration_no_replace BEFORE INSERT ON keyed_child_declaration
WHEN EXISTS (SELECT 1 FROM keyed_child_declaration)
BEGIN SELECT RAISE(ABORT, 'keyed declaration is immutable'); END;
CREATE TRIGGER keyed_child_declaration_no_update BEFORE UPDATE ON keyed_child_declaration
BEGIN SELECT RAISE(ABORT, 'keyed declaration is immutable'); END;
CREATE TRIGGER keyed_child_declaration_no_delete BEFORE DELETE ON keyed_child_declaration
BEGIN SELECT RAISE(ABORT, 'keyed declaration is immutable'); END;

CREATE TRIGGER keyed_child_binding_closed BEFORE INSERT ON keyed_child_binding
WHEN EXISTS (SELECT 1 FROM keyed_child_seal)
  OR EXISTS (SELECT 1 FROM invocation WHERE (run, revision, task) = (NEW.run, NEW.revision, NEW.task))
BEGIN SELECT RAISE(ABORT, 'keyed bindings require fresh child admission'); END;
CREATE TRIGGER keyed_child_binding_no_update BEFORE UPDATE ON keyed_child_binding
BEGIN SELECT RAISE(ABORT, 'keyed binding is immutable'); END;
CREATE TRIGGER keyed_child_binding_no_delete BEFORE DELETE ON keyed_child_binding
BEGIN SELECT RAISE(ABORT, 'keyed binding is immutable'); END;

CREATE TRIGGER keyed_child_seal_no_replace BEFORE INSERT ON keyed_child_seal
WHEN EXISTS (SELECT 1 FROM keyed_child_seal)
BEGIN SELECT RAISE(ABORT, 'keyed seal is immutable'); END;
CREATE TRIGGER keyed_child_seal_no_update BEFORE UPDATE ON keyed_child_seal
BEGIN SELECT RAISE(ABORT, 'keyed seal is immutable'); END;
CREATE TRIGGER keyed_child_seal_no_delete BEFORE DELETE ON keyed_child_seal
BEGIN SELECT RAISE(ABORT, 'keyed seal is immutable'); END;

DROP TRIGGER preview_object_plan_closed;
CREATE TRIGGER preview_object_plan_closed BEFORE INSERT ON invocation
WHEN EXISTS (SELECT 1 FROM preview_object_plan)
    AND (EXISTS (SELECT 1 FROM keyed_child_seal)
         OR NOT EXISTS (SELECT 1 FROM keyed_child_binding b
             WHERE (b.run, b.revision, b.task, b.inputs) = (NEW.run, NEW.revision, NEW.task, NEW.inputs)))
BEGIN SELECT RAISE(ABORT, 'ordinary object graph is closed'); END;
