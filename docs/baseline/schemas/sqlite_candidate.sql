-- DESIGN-DERIVED PHYSICAL PROJECTION. Not a production migration or qualified engine.
-- No WAL is enabled here. Runtime preflight/advisory/build checks precede operational use.
-- UInt wire fields are decimal strings; SQLite sequence/generation counters are bounded
-- to signed 64-bit nonnegative INTEGER and overflow fails before increment.
PRAGMA foreign_keys = ON;
CREATE TABLE schema_info (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1),
  schema_major INTEGER NOT NULL CHECK(schema_major=1),
  schema_minor INTEGER NOT NULL CHECK(schema_minor>=0),
  selected_store TEXT NOT NULL CHECK(selected_store IN ('SQLITE_WAL','SQLITE_ROLLBACK')),
  schema_digest TEXT NOT NULL CHECK(length(schema_digest)=71)
) STRICT;
CREATE TABLE records (
  record_id TEXT PRIMARY KEY,
  domain TEXT NOT NULL,
  format_major INTEGER NOT NULL CHECK(format_major=1),
  canonical_body BLOB NOT NULL,
  body_digest TEXT NOT NULL CHECK(length(body_digest)=71),
  created_sequence INTEGER NOT NULL CHECK(created_sequence>=0)
) STRICT;
CREATE TABLE workspace_header (
  workspace_id TEXT PRIMARY KEY,
  incarnation TEXT NOT NULL UNIQUE,
  generation INTEGER NOT NULL CHECK(generation>=1),
  status TEXT NOT NULL CHECK(status IN ('ACTIVE','INACTIVE_RESTORED','MIGRATING','QUARANTINED')),
  head_acceptance TEXT,
  last_sequence INTEGER NOT NULL CHECK(last_sequence>=0),
  profile_id TEXT NOT NULL REFERENCES records(record_id),
  FOREIGN KEY(head_acceptance) REFERENCES accepted_events(event_id) DEFERRABLE INITIALLY DEFERRED
) STRICT;
CREATE TABLE facts (
  sequence INTEGER PRIMARY KEY CHECK(sequence>=1),
  incarnation TEXT NOT NULL,
  owner_generation INTEGER NOT NULL CHECK(owner_generation>=1),
  entity_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  canonical_body BLOB NOT NULL,
  body_digest TEXT NOT NULL CHECK(length(body_digest)=71),
  causal_sequence INTEGER,
  wall_utc TEXT NOT NULL,
  boot_identity TEXT,
  monotonic_observation TEXT,
  FOREIGN KEY(causal_sequence) REFERENCES facts(sequence)
) STRICT;
CREATE INDEX facts_entity_cut ON facts(entity_id, sequence DESC);
CREATE INDEX facts_kind_cut ON facts(kind, sequence);
CREATE TABLE intents (
  intent_id TEXT PRIMARY KEY,
  incarnation TEXT NOT NULL,
  operation TEXT NOT NULL,
  request_digest TEXT NOT NULL CHECK(length(request_digest)=71),
  state TEXT NOT NULL CHECK(state IN ('RECORDED','COMMITTED','BLOCKED','UNCERTAIN')),
  receipt_record_id TEXT REFERENCES records(record_id),
  committed_sequence INTEGER REFERENCES facts(sequence)
) STRICT;
CREATE TABLE runs (
  run_id TEXT PRIMARY KEY REFERENCES records(record_id),
  parent_run_id TEXT REFERENCES runs(run_id),
  request_id TEXT NOT NULL REFERENCES intents(intent_id),
  plan_id TEXT NOT NULL REFERENCES records(record_id),
  projection_state TEXT NOT NULL,
  last_sequence INTEGER NOT NULL REFERENCES facts(sequence)
) STRICT;
CREATE TABLE attempts (
  attempt_id TEXT PRIMARY KEY REFERENCES records(record_id),
  run_id TEXT NOT NULL REFERENCES runs(run_id),
  unit_id TEXT NOT NULL,
  retry_index INTEGER NOT NULL CHECK(retry_index>=0),
  previous_attempt_id TEXT REFERENCES attempts(attempt_id),
  projection_state TEXT NOT NULL,
  last_sequence INTEGER NOT NULL REFERENCES facts(sequence),
  UNIQUE(run_id, unit_id, retry_index)
) STRICT;
CREATE TABLE segments (
  segment_id TEXT PRIMARY KEY REFERENCES records(record_id),
  attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id),
  segment_index INTEGER NOT NULL CHECK(segment_index>=0),
  launch_intent_id TEXT NOT NULL REFERENCES intents(intent_id),
  process_registration_id TEXT REFERENCES records(record_id),
  process_state TEXT NOT NULL CHECK(process_state IN ('NOT_SPAWNED','GATED','RUNNING','QUIESCENT','UNRESOLVED')),
  last_sequence INTEGER NOT NULL REFERENCES facts(sequence),
  UNIQUE(attempt_id,segment_index)
) STRICT;
CREATE TABLE objects (
  blob_digest TEXT PRIMARY KEY CHECK(length(blob_digest)=71),
  size_decimal TEXT NOT NULL,
  availability TEXT NOT NULL CHECK(availability IN ('AVAILABLE_VERIFIED','UNAVAILABLE','CORRUPT','DELETING','ERASED')),
  verification_record_id TEXT REFERENCES records(record_id),
  last_sequence INTEGER NOT NULL REFERENCES facts(sequence)
) STRICT;
CREATE TABLE results (
  result_id TEXT PRIMARY KEY REFERENCES records(record_id),
  blob_digest TEXT REFERENCES objects(blob_digest),
  codec TEXT NOT NULL,
  codec_version INTEGER NOT NULL CHECK(codec_version>=1),
  schema_record_id TEXT REFERENCES records(record_id)
) STRICT;
CREATE TABLE outputs (
  attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id),
  unit_id TEXT NOT NULL,
  presence TEXT NOT NULL CHECK(presence IN ('PRESENT','ABSENT')),
  result_id TEXT REFERENCES results(result_id),
  optional_contract_id TEXT REFERENCES records(record_id),
  PRIMARY KEY(attempt_id,unit_id),
  CHECK((presence='PRESENT' AND result_id IS NOT NULL AND optional_contract_id IS NULL)
     OR (presence='ABSENT' AND result_id IS NULL AND optional_contract_id IS NOT NULL))
) STRICT;
CREATE TABLE checks (
  check_id TEXT PRIMARY KEY REFERENCES records(record_id),
  subject_digest TEXT NOT NULL,
  validator_identity TEXT NOT NULL,
  verdict TEXT NOT NULL CHECK(verdict IN ('PASS','FAIL','ERROR','NOT_RUN')),
  required INTEGER NOT NULL CHECK(required IN (0,1)),
  attempt_id TEXT REFERENCES attempts(attempt_id)
) STRICT;
CREATE INDEX checks_subject_validator ON checks(subject_digest,validator_identity);
CREATE TABLE candidates (
  candidate_id TEXT PRIMARY KEY REFERENCES records(record_id),
  base_acceptance TEXT,
  result_set_digest TEXT NOT NULL,
  policy_id TEXT NOT NULL REFERENCES records(record_id),
  FOREIGN KEY(base_acceptance) REFERENCES accepted_events(event_id) DEFERRABLE INITIALLY DEFERRED
) STRICT;
CREATE TABLE candidate_outputs (
  candidate_id TEXT NOT NULL REFERENCES candidates(candidate_id),
  unit_id TEXT NOT NULL,
  result_id TEXT REFERENCES results(result_id),
  optional_absence_record_id TEXT REFERENCES records(record_id),
  PRIMARY KEY(candidate_id,unit_id),
  CHECK((result_id IS NOT NULL AND optional_absence_record_id IS NULL)
     OR (result_id IS NULL AND optional_absence_record_id IS NOT NULL))
) STRICT;
CREATE TABLE accepted_events (
  event_id TEXT PRIMARY KEY REFERENCES records(record_id),
  incarnation TEXT NOT NULL,
  parent_event TEXT REFERENCES accepted_events(event_id),
  candidate_id TEXT NOT NULL REFERENCES candidates(candidate_id),
  intent_id TEXT NOT NULL UNIQUE REFERENCES intents(intent_id),
  request_digest TEXT NOT NULL,
  reason TEXT NOT NULL CHECK(reason IN ('GENESIS','PUBLISH','ROLLBACK','RESTORE_IMPORT')),
  committed_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence)
) STRICT;
CREATE TABLE plans (
  plan_id TEXT PRIMARY KEY REFERENCES records(record_id),
  incarnation TEXT NOT NULL,
  baseline_acceptance TEXT NOT NULL REFERENCES accepted_events(event_id),
  definition_id TEXT NOT NULL REFERENCES records(record_id),
  environment_id TEXT NOT NULL REFERENCES records(record_id),
  profile_id TEXT NOT NULL REFERENCES records(record_id)
) STRICT;
CREATE TABLE expansions (
  expansion_id TEXT PRIMARY KEY REFERENCES records(record_id),
  rows_blob TEXT NOT NULL REFERENCES objects(blob_digest),
  cardinality_decimal TEXT NOT NULL,
  key_set_digest TEXT NOT NULL,
  order_digest TEXT NOT NULL
) STRICT;
CREATE TABLE effects (
  effect_intent_id TEXT PRIMARY KEY REFERENCES intents(intent_id),
  scope_id TEXT NOT NULL,
  operation_key TEXT NOT NULL,
  argument_digest TEXT NOT NULL,
  contract_id TEXT REFERENCES records(record_id),
  projection_state TEXT NOT NULL CHECK(projection_state IN
    ('INTENT_RECORDED','DISPATCH_POSSIBLE','CONFIRMED_APPLIED','CONFIRMED_NOT_APPLIED','UNCERTAIN')),
  last_sequence INTEGER NOT NULL REFERENCES facts(sequence),
  UNIQUE(scope_id,operation_key)
) STRICT;
CREATE TABLE occurrences (
  schedule_identity TEXT NOT NULL,
  interval_key TEXT NOT NULL,
  schedule_revision TEXT NOT NULL,
  run_intent_id TEXT NOT NULL UNIQUE REFERENCES intents(intent_id),
  PRIMARY KEY(schedule_identity,interval_key,schedule_revision)
) STRICT;
CREATE TABLE retention_roots (
  root_id TEXT PRIMARY KEY REFERENCES records(record_id),
  root_kind TEXT NOT NULL,
  owner_id TEXT NOT NULL,
  active INTEGER NOT NULL CHECK(active IN(0,1)),
  last_sequence INTEGER NOT NULL REFERENCES facts(sequence)
) STRICT;
CREATE TABLE root_references (
  root_id TEXT NOT NULL REFERENCES retention_roots(root_id),
  target_id TEXT NOT NULL,
  target_kind TEXT NOT NULL CHECK(target_kind IN ('RECORD','BLOB')),
  PRIMARY KEY(root_id,target_kind,target_id)
) STRICT;
CREATE INDEX roots_by_target ON root_references(target_kind,target_id,root_id);
CREATE TABLE deletions (
  deletion_intent_id TEXT PRIMARY KEY REFERENCES intents(intent_id),
  target_id TEXT NOT NULL,
  target_kind TEXT NOT NULL CHECK(target_kind IN('RECORD','BLOB')),
  state TEXT NOT NULL CHECK(state IN('DELETING','ERASED','DELETE_FAILED')),
  tombstone_record_id TEXT REFERENCES records(record_id),
  last_sequence INTEGER NOT NULL REFERENCES facts(sequence)
) STRICT;
-- Authoritative immutability, intent digest equality, source/capability validation,
-- legal reducer transitions, exact as-of projections, content durability and CAS
-- are checked by the sole owner API and real qualification. DDL alone proves none.
