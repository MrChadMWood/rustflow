-- DESIGN REFERENCE: versioned projection example, not a production migration.
-- Facts remain authoritative. C04 maintains nonoverlapping intervals atomically.
CREATE TABLE read_projection_versions (
  projection_name TEXT NOT NULL,
  projection_version TEXT NOT NULL,
  entity_key TEXT NOT NULL,
  valid_from INTEGER NOT NULL CHECK(valid_from >= 0),
  valid_to INTEGER CHECK(valid_to IS NULL OR valid_to > valid_from),
  tombstone INTEGER NOT NULL CHECK(tombstone IN (0,1)),
  body BLOB NOT NULL,
  PRIMARY KEY(projection_name, projection_version, entity_key, valid_from)
) STRICT;
CREATE UNIQUE INDEX read_projection_one_current
 ON read_projection_versions(projection_name, projection_version, entity_key)
 WHERE valid_to IS NULL;
CREATE INDEX read_projection_cut
 ON read_projection_versions(projection_name, projection_version, entity_key, valid_from DESC);
-- As-of predicate: valid_from <= :cut AND (valid_to IS NULL OR :cut < valid_to).
-- Keyset pages also bind query/projection version/cut and entity_key > :after.
-- No tombstone removal or version GC below a live/retained cut. Writers validate
-- all predecessor intervals and source fact identity; SQL shape is not that proof.
