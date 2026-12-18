# Attempt lifecycle records (SQLite format 102, PostgreSQL `flow_native_v1`)

This record is the data source for the run and attempt read model. It is
additive: no existing table, transition or report changes meaning.

## Clocks

- Coordinator instants use the database clock: SQLite
  `CAST(round(unixepoch('subsec') * 1000) AS INTEGER)`, PostgreSQL
  `floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint`. Both are
  integer milliseconds since the Unix epoch.
- Worker-reported instants (`worker_started_at_ms`, `worker_finished_at_ms`)
  come from the worker's own clock and are only stored as reported.

## Recording

Triggers write the coordinator instants inside the transaction of the
transition they record. A new transition site is covered automatically, and
no extra statement or round trip is added.

| Event | SQLite trigger | PostgreSQL trigger (function) |
|---|---|---|
| Invocation inserted | `invocation_lifecycle_submitted` | `record_invocation_submitted` |
| Attempt inserted (claim) | `attempt_lifecycle_claimed` | `record_attempt_claimed` |
| Live lease deadline increased | `attempt_lifecycle_renewed` | `record_attempt_renewed` |
| First state change out of live dispatch | `attempt_lifecycle_ended` | `record_attempt_ended` |

The PostgreSQL triggers are `AFTER ... FOR EACH ROW`, `ENABLE ALWAYS`, and use
`WHEN` clauses. Their functions set `search_path TO pg_catalog`.

`ready_at_ms` is computed at claim time. It is the latest of these instants,
capped at the claim:

- the invocation's submission;
- the end of the previous epoch's attempt;
- that attempt's retry eligibility (SQLite `preview_retry_failure.eligible_at_ms`,
  PostgreSQL `attempt.retry_eligible_ms`);
- the end of each predecessor's accepted attempt.

Deferral eligibility is not included.

`ended_as` records the state entered first: SQLite `expired`, `held`,
`accepted`, `retry_failed` or `deferred`; PostgreSQL `expired`, `held`,
`complete`, `retry_scheduled` or `deferred`. A later state change does not
alter it. The only later change accepted by restore validation is to `held`
on restore activation.

## Schema

`worker` gains four columns, bound once at registration:

- `host`: the node name. It is `RUSTFLOW_NODE_NAME` if set, otherwise
  `/proc/sys/kernel/hostname`, otherwise `HOSTNAME`. It has 1–253 bytes of
  `[A-Za-z0-9_.:-]`.
- `slot` and `slots`: both NULL or both set, with `1 <= slots <= 4096` and
  `0 <= slot < slots`.
- `registered_at_ms`: the database clock.

PostgreSQL bounds these columns with constraint `worker_host_v1`.

Unconfigured local workers record slot `index - 1` of the process group's
worker count. Configured placement workers record their position in the
accepted snapshot. Other registrations record the node only.

`invocation_lifecycle (run, revision, task, submitted_at_ms)` has one row per
invocation. On PostgreSQL it has a foreign key to `invocation` and the
constraint `invocation_lifecycle_v1`.

`attempt_lifecycle` has one row per attempt. On PostgreSQL it has a foreign
key to `attempt(id)` and the constraint `attempt_lifecycle_v1`. Its columns:

- `attempt`, `ready_at_ms`, `claimed_at_ms` (`>= ready_at_ms`)
- `renewals` (`>= 0`) and `last_renewed_at_ms`, which is NULL exactly when
  `renewals = 0`
- `ended_at_ms` and `ended_as`, both NULL or both set
- `reported` (SQLite 0/1, PostgreSQL boolean), which requires an end
- `worker_started_at_ms`, `worker_finished_at_ms` (`>= started`), `cpu_ms`,
  `peak_rss_bytes` and `failure_message` (1–1,024 bytes). All of these are
  NULL unless `reported`.

PostgreSQL `check_format` requires:

- the four new `worker` columns and the `worker_host_v1` constraint;
- both new tables with their validated constraints and the 13
  `attempt_lifecycle` columns;
- the four triggers, matched exactly like the existing triggers and enabled
  `ALWAYS`.

The SQLite open check compares the schema with a fresh format-102 install.

## Worker report

The plain local worker (`python -I -m flow_sdk._local_worker`) can append one
line after its compact reply object: `\n` followed by a JSON object. The
object has `started_at_ms` and `finished_at_ms`, optional `cpu_ms` and
`peak_rss_bytes`, and an optional `error: {"type", "message"}`.

- CPU is the body's own and child CPU from `getrusage`. Peak RSS is the
  larger `ru_maxrss` of the process and its children, in bytes.
- The worker omits the error, then the whole line, if the reply would exceed
  6,144 bytes.
- `flow-local` splits the line only for that module. It drops an unparsable
  or invalid report, so a report never changes an outcome.
- `flow-local` redacts the error with `flow_model::native_lifecycle::redact_failure`
  and keeps it only for an attempt that did not succeed.

The runner stages the report on its store handle:

- SQLite: `SqliteTaskStore::stage_attempt_report`
- PostgreSQL: `PostgresTasks::stage_attempt_report` or the acceptance owner's
  `Acceptance::stage_attempt_report`

The next command transaction that finds the attempt ended records the report
before commit. This is normally the completion, retry or deferral that ended
the attempt. The report is recorded at most once and is rejected as failure
text on a successful acceptance. The runner clears an unrecorded report after
the attempt.

## Retention boundary

`failure_message` is the only place a task's exception text is retained. The
worker sends only the class and `str(exc)`: no traceback, source text, path,
stdout, stderr or payload. Plans, receipts, result bundles, retry and deferral
records and every other table carry no exception text. Readers project the
stored message unchanged, as `flow inspect --attempts` and the workspace
catalog read do.

Installed lanes check both sides with `tests/installed/failure_retention.py`.
A failing fixture raises a plain marker, a `password=` value and a
40-character key. The marker must appear exactly in `failure_message` and in
no other column. The two credential-shaped values must appear only as
`[REDACTED]`, so they are absent from all raw store bytes and command output.

## Redaction rule

`redact_failure(class, message)` produces `Class: message`:

1. The class must be a dotted identifier of at most 128 bytes with no run that
   step 3 would redact; otherwise it is `Error`. Input beyond 16 KiB is ignored.
2. Control, line-break and bidirectional or invisible characters become
   spaces. Whitespace collapses and the result is trimmed.
3. These parts become `[REDACTED]`:
   - URL user information;
   - the value of a `key=value` or `key:value` pair whose key contains
     `password`, `passwd`, `pwd`, `secret`, `token`, `apikey`, `api_key`,
     `api-key`, `access_key`, `accesskey`, `private_key`, `credential`,
     `authorization` or `cookie`, including the next word after such a key
     ending in `=` or `:`;
   - the word after `Bearer`, `Basic` or `Token`, including after
     `Authorization:`;
   - each run of 32 or more `[A-Za-z0-9+/=_-]` characters with both a letter
     and a digit;
   - each `AKIA`/`ASIA` access key ID.
4. The result is cut on a character boundary to 1,024 bytes, ending with
   ` [truncated]`.

The rule is idempotent. `valid_failure_message` checks stored text: non-empty,
at most 1,024 bytes, trimmed, no hidden characters and no double spaces.

## Read paths

- `SqliteTaskStore::lifecycle_snapshot` and `attempt_lifecycle`
- `PostgresTasks::lifecycle_snapshot`, `inspect_lifecycle(&mut Client)` (one
  read-only repeatable-read snapshot after `check_format`) and
  `attempt_lifecycle`

Each returns `flow_model::native_lifecycle::{LifecycleSnapshot, RunLifecycle,
WorkerRecord, AttemptLifecycle}`. A run summary is derived per `(run, revision)`:
invocation and attempt counts, `created_at_ms` (first submission),
`started_at_ms` (first claim), `last_ended_at_ms` and live attempts.

`flow inspect --attempts` (`flow-local inspect-attempts`) writes `version`,
`clock`, `read_at_ms`, `runs` (with `finished_at_ms` set once no attempt is
live and every task is terminal or blocked by an unsuccessful predecessor),
`workers` and `attempts` as JSON.

## Restore validation

SQLite `validate_history_at` and PostgreSQL `validate_task_history_in` refuse
a copy in any of these cases:

- an attempt or invocation has no lifecycle row;
- `ended_at_ms` disagrees with live dispatch;
- `ended_as` differs from the attempt state other than by a later `held`;
- an accepted success has failure text;
- a stored failure message fails `valid_failure_message`.

## Tests

- `cargo test -p flow-model native_lifecycle`
- `cargo test -p flow-store --lib native_task::lifecycle`
- `RUSTFLOW_TEST_POSTGRES_LIFECYCLE=... cargo test -p flow-store-postgres --features unix-control --test lifecycle_postgres -- --ignored`
- `python3 -B tests/installed/attempt_lifecycle.py WHEEL [--postgres]`
