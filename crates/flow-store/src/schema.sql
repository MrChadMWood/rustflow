-- LF-T005 implementation subset of D07; no automatic migrations or WAL pragma.
CREATE TABLE schema_info (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 schema_major INTEGER NOT NULL CHECK(schema_major=1),
 selected_store TEXT NOT NULL CHECK(selected_store='SQLITE_WAL'),
 schema_digest TEXT NOT NULL
) STRICT;
CREATE TABLE records (
 record_id TEXT PRIMARY KEY, domain TEXT NOT NULL, format_major INTEGER NOT NULL CHECK(format_major=1),
 canonical_body BLOB NOT NULL, body_digest TEXT NOT NULL,
 created_sequence INTEGER NOT NULL CHECK(created_sequence>=1)
) STRICT;
CREATE TABLE workspace_header (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), workspace_id TEXT NOT NULL UNIQUE,
 incarnation TEXT NOT NULL UNIQUE, generation INTEGER NOT NULL CHECK(generation>=1),
 status TEXT NOT NULL CHECK(status='ACTIVE'), head_acceptance TEXT NOT NULL,
 last_sequence INTEGER NOT NULL CHECK(last_sequence>=1), profile_id TEXT NOT NULL REFERENCES records(record_id),
 record_count INTEGER NOT NULL CHECK(record_count>=4), accepted_event_count INTEGER NOT NULL CHECK(accepted_event_count>=1),
 candidate_output_count INTEGER NOT NULL CHECK(candidate_output_count>=0),
 FOREIGN KEY(head_acceptance) REFERENCES accepted_events(event_id) DEFERRABLE INITIALLY DEFERRED
) STRICT;
CREATE TABLE facts (
 sequence INTEGER PRIMARY KEY CHECK(sequence>=1), incarnation TEXT NOT NULL,
 owner_generation INTEGER NOT NULL CHECK(owner_generation>=1), entity_id TEXT NOT NULL,
 kind TEXT NOT NULL, canonical_body BLOB NOT NULL, body_digest TEXT NOT NULL,
 causal_sequence INTEGER REFERENCES facts(sequence), wall_utc TEXT NOT NULL
) STRICT;
CREATE INDEX facts_entity_cut ON facts(entity_id,sequence);
CREATE TABLE intents (
 intent_id TEXT PRIMARY KEY, incarnation TEXT NOT NULL, operation TEXT NOT NULL,
 request_digest TEXT NOT NULL, receipt_body BLOB NOT NULL, receipt_digest TEXT NOT NULL,
 committed_sequence INTEGER NOT NULL REFERENCES facts(sequence)
) STRICT;
CREATE TABLE candidates (
 candidate_id TEXT PRIMARY KEY REFERENCES records(record_id), base_acceptance TEXT,
 result_set_digest TEXT NOT NULL, policy_id TEXT NOT NULL REFERENCES records(record_id),
 FOREIGN KEY(base_acceptance) REFERENCES accepted_events(event_id) DEFERRABLE INITIALLY DEFERRED
) STRICT;
CREATE TABLE candidate_outputs (
 candidate_id TEXT NOT NULL REFERENCES candidates(candidate_id), unit_id TEXT NOT NULL,
 result_id TEXT NOT NULL REFERENCES records(record_id), PRIMARY KEY(candidate_id,unit_id)
) STRICT;
CREATE TABLE accepted_events (
 event_id TEXT PRIMARY KEY REFERENCES records(record_id), incarnation TEXT NOT NULL,
 parent_event TEXT REFERENCES accepted_events(event_id), candidate_id TEXT NOT NULL REFERENCES candidates(candidate_id),
 intent_id TEXT NOT NULL UNIQUE REFERENCES intents(intent_id), request_digest TEXT NOT NULL,
 reason TEXT NOT NULL CHECK(reason='GENESIS'), committed_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence)
) STRICT;
CREATE TABLE read_projection_versions (
 projection_name TEXT NOT NULL, projection_version TEXT NOT NULL, entity_key TEXT NOT NULL,
 valid_from INTEGER NOT NULL CHECK(valid_from>=1), valid_to INTEGER CHECK(valid_to IS NULL OR valid_to>valid_from),
 tombstone INTEGER NOT NULL CHECK(tombstone IN (0,1)), body BLOB NOT NULL, body_digest TEXT NOT NULL,
 PRIMARY KEY(projection_name,projection_version,entity_key,valid_from),
 FOREIGN KEY(valid_from) REFERENCES facts(sequence)
) STRICT;
CREATE UNIQUE INDEX read_projection_one_current ON read_projection_versions(projection_name,projection_version,entity_key) WHERE valid_to IS NULL;
