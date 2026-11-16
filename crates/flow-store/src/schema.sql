-- LF-T005 implementation subset of D07; no automatic migrations or WAL pragma.
-- Credential driver v1 binds operator resources, native build selection and permission-sealed reports; older contexts refuse without migration.
-- Named stage set v1 binds every file port, byte limit and installed/retained disposition; earlier receipts refuse without migration.
-- Output-set v1: exact command/port slots and explicit task-only plan units; older candidates refuse without migration.
-- SDK bundle v1 contexts bind the complete package digest; old single-source SDK contexts refuse without migration.
-- Candidate file-DATA task contexts bind native content observations before grant.
-- Runtime context inputs bind native identities only at fenced admission.
-- Secret inputs retain only declared reference/scope metadata in task contexts.
-- Grouped constructions retain native-revalidated CFG-1 requests/resolution proofs.
-- Explicit schema_defaults requests lower annotations only at their named defaults layer.
CREATE TABLE source_commands (
 command_id TEXT PRIMARY KEY,
 intended_sequence INTEGER NOT NULL UNIQUE,
 terminal_sequence INTEGER UNIQUE
) STRICT;
CREATE UNIQUE INDEX one_unfinished_source ON source_commands((1)) WHERE terminal_sequence IS NULL;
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
CREATE INDEX facts_launch_cut ON facts(sequence) WHERE kind='LAUNCH_TRANSITION';
-- Stage identity contract v1: older candidate schemas reject rather than infer
-- a durable launch/stage binding from a surviving pathname.
CREATE UNIQUE INDEX facts_artifact_stage ON facts(entity_id) WHERE kind='ARTIFACT_STAGE_REGISTERED';
CREATE INDEX facts_task_admitted_cut ON facts(sequence) WHERE kind='TASK_ADMITTED';
CREATE TABLE intents (
 intent_id TEXT PRIMARY KEY, incarnation TEXT NOT NULL, operation TEXT NOT NULL,
 request_digest TEXT NOT NULL, receipt_body BLOB NOT NULL, receipt_digest TEXT NOT NULL,
 committed_sequence INTEGER NOT NULL REFERENCES facts(sequence)
) STRICT;
CREATE TABLE candidates (
 candidate_id TEXT PRIMARY KEY REFERENCES records(record_id), base_acceptance TEXT,
 result_set_digest TEXT, policy_id TEXT NOT NULL REFERENCES records(record_id),
 publication_root_id TEXT REFERENCES records(record_id),
 CHECK((result_set_digest IS NOT NULL AND publication_root_id IS NULL) OR
       (result_set_digest IS NULL AND publication_root_id IS NOT NULL)),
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
 reason TEXT NOT NULL CHECK(reason IN ('GENESIS','POLICY_ACTIVATION','PUBLISH')), committed_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence)
) STRICT;
CREATE TABLE read_projection_versions (
 projection_name TEXT NOT NULL, projection_version TEXT NOT NULL, entity_key TEXT NOT NULL,
 valid_from INTEGER NOT NULL CHECK(valid_from>=1), valid_to INTEGER CHECK(valid_to IS NULL OR valid_to>valid_from),
 tombstone INTEGER NOT NULL CHECK(tombstone IN (0,1)), body BLOB NOT NULL, body_digest TEXT NOT NULL,
 PRIMARY KEY(projection_name,projection_version,entity_key,valid_from),
 FOREIGN KEY(valid_from) REFERENCES facts(sequence)
) STRICT;
CREATE UNIQUE INDEX read_projection_one_current ON read_projection_versions(projection_name,projection_version,entity_key) WHERE valid_to IS NULL;
-- Launch state is a fact-derived projection; no worker can write this lane.
CREATE TABLE launches (
 launch_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL UNIQUE, request_digest TEXT NOT NULL,
 incarnation TEXT NOT NULL, owner_generation INTEGER NOT NULL CHECK(owner_generation>=1),
 state TEXT NOT NULL CHECK(state IN ('INTENT','REGISTERED','PERMITTED','QUIESCENT','UNCERTAIN')),
 body BLOB NOT NULL, body_digest TEXT NOT NULL, last_sequence INTEGER NOT NULL REFERENCES facts(sequence)
) STRICT;
CREATE INDEX launches_unfinished ON launches(state,launch_id) WHERE state!='QUIESCENT';
CREATE UNIQUE INDEX launches_sequence ON launches(last_sequence);
-- Source capture binds its command before installing bytes; it never launches code.
CREATE TABLE source_capture_intents (
 intent_id TEXT PRIMARY KEY, body BLOB NOT NULL, body_digest TEXT NOT NULL,
 committed_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence)
) STRICT;
-- Durable operator planning scope, not an execution permit or task queue.
CREATE TABLE plan_requests (
 command_id TEXT PRIMARY KEY REFERENCES intents(intent_id), body BLOB NOT NULL,
 body_digest TEXT NOT NULL, committed_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence)
) STRICT;
-- One construction command never automatically reruns after an uncertain import.
CREATE TABLE constructions (
 intent_id TEXT PRIMARY KEY, request_digest TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('INTENDED','COMMITTED')),
 body BLOB NOT NULL, body_digest TEXT NOT NULL,
 last_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence)
) STRICT;
-- Owner-scoped runtime reservations; unresolved admission is never free capacity.
CREATE TABLE runtime_admissions (
 command_id TEXT PRIMARY KEY REFERENCES intents(intent_id), request_digest TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('ADMITTED','TERMINAL')), body BLOB NOT NULL, body_digest TEXT NOT NULL,
 committed_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence),
 terminal_sequence INTEGER UNIQUE REFERENCES facts(sequence),
 channel_id TEXT NOT NULL UNIQUE
) STRICT;
CREATE INDEX runtime_admissions_active ON runtime_admissions(state,command_id) WHERE state='ADMITTED';
CREATE TABLE task_completions (
 command_id TEXT PRIMARY KEY REFERENCES runtime_admissions(command_id),
 message_id TEXT NOT NULL UNIQUE, message_digest TEXT NOT NULL,
 body BLOB NOT NULL, body_digest TEXT NOT NULL,
 committed_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence)
) STRICT;
-- A producing command identifies one admitted attempt. Content Result identity
-- is independent of its exact port and explicit presence in that attempt.
CREATE TABLE task_output_slots (
 command_id TEXT NOT NULL REFERENCES runtime_admissions(command_id),
 output_name TEXT NOT NULL CHECK(length(CAST(output_name AS BLOB)) BETWEEN 1 AND 1024),
 codec TEXT NOT NULL CHECK(codec IN ('json','file')),
 presence TEXT NOT NULL CHECK(presence IN ('PRESENT','ABSENT')),
 result_id TEXT REFERENCES records(record_id), body BLOB NOT NULL, body_digest TEXT NOT NULL,
 committed_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence),
 PRIMARY KEY(command_id,output_name),
 CHECK((presence='PRESENT' AND result_id IS NOT NULL) OR (presence='ABSENT' AND result_id IS NULL))
) STRICT;
CREATE INDEX task_output_result_birth ON task_output_slots(result_id,committed_sequence);
CREATE TABLE runtime_workers (
 segment_id TEXT PRIMARY KEY REFERENCES records(record_id),
 admission_id TEXT NOT NULL UNIQUE REFERENCES runtime_admissions(command_id),
 launch_id TEXT NOT NULL UNIQUE REFERENCES launches(launch_id),
 state TEXT NOT NULL CHECK(state IN ('REGISTERED','PERMITTED')),
 body BLOB NOT NULL, body_digest TEXT NOT NULL,
 last_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence)
) STRICT;
-- File-output bound-contract v2: intents/receipts bind a finite producer file
-- limit; the exact schema digest rejects earlier unbounded candidate records.
-- One opaque argv output per launch; no workflow/publication authority.
CREATE INDEX facts_file_output_intended ON facts(sequence) WHERE kind='FILE_OUTPUT_INTENDED';
CREATE TABLE file_outputs (
 intent_id TEXT PRIMARY KEY REFERENCES intents(intent_id),
 launch_id TEXT NOT NULL UNIQUE REFERENCES launches(launch_id),
 request BLOB NOT NULL, request_digest TEXT NOT NULL,
 intent_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence),
 terminal_body BLOB, terminal_digest TEXT, terminal_sequence INTEGER UNIQUE REFERENCES facts(sequence),
 CHECK((terminal_sequence IS NULL AND terminal_body IS NULL AND terminal_digest IS NULL) OR
       (terminal_sequence IS NOT NULL AND terminal_body IS NOT NULL AND terminal_digest IS NOT NULL))
) STRICT;
CREATE UNIQUE INDEX one_file_output_pending ON file_outputs((1)) WHERE terminal_sequence IS NULL;
-- Retention-only quarantine pins both names before rename; output intent stays pending.
-- Outcome-bound retention v2 preserves the exact observed producer receipt;
-- earlier candidate schemas cannot silently infer those new receipt fields.
CREATE TABLE stage_quarantines (
 intent_id TEXT PRIMARY KEY REFERENCES intents(intent_id), output_intent_id TEXT NOT NULL UNIQUE REFERENCES file_outputs(intent_id),
 intended_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence), terminal_sequence INTEGER UNIQUE REFERENCES facts(sequence)
) STRICT;
-- Shared workflow admission v5: one owner-bound run/plan, no implicit takeover.
CREATE TABLE workflows (
 command_id TEXT PRIMARY KEY REFERENCES intents(intent_id), intended_sequence INTEGER NOT NULL UNIQUE REFERENCES facts(sequence),
 terminal_sequence INTEGER UNIQUE REFERENCES facts(sequence)
) STRICT;
CREATE INDEX workflows_active ON workflows(terminal_sequence);
CREATE UNIQUE INDEX workflow_intent_fact ON facts(entity_id) WHERE kind='WORKFLOW_INTENDED';
CREATE INDEX workflow_intent_cut ON facts(sequence) WHERE kind='WORKFLOW_INTENDED';
CREATE UNIQUE INDEX workflow_completion_fact ON facts(entity_id) WHERE kind='WORKFLOW_COMPLETED';
CREATE TABLE workflow_tasks (
 command_id TEXT PRIMARY KEY, workflow_id TEXT NOT NULL REFERENCES workflows(command_id), task_path TEXT NOT NULL,
 UNIQUE(workflow_id,task_path)
) STRICT;
-- Derived source authority lookup; always rechecked against the native intent.
CREATE TABLE source_construction_links (
 construction_id TEXT PRIMARY KEY, source_command_id TEXT NOT NULL UNIQUE REFERENCES source_commands(command_id),
 intended_sequence INTEGER NOT NULL REFERENCES facts(sequence)
) STRICT;
