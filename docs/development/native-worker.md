# Native ordinary task worker

`flow_runtime::native_worker::run_ordinary` consumes the
[native command seam](native-task-commands.md). Give it a backend command handle,
a prebound invocation key, a registered process's worker incarnation, a lease,
the task body, and an outcome encoder. There is no run owner. The worker calls
the body only after confirmed admission, outside the claim transaction. No
admission (including losing a same-task race) runs neither callback. An uncertain
claim acknowledgement does not authorize dispatch.

A body returning `false` or `None` succeeds just like any other ordinary
return. The runtime prepares the outcome outside SQL and automatically submits
`Succeeded` using a commit ID derived from the admitted fence. The encoder must
prepare nonsecret bytes; only their digest and fenced control metadata enter
the command. Hashing a raw credential is not a redaction strategy. Outcome bytes
and artifact durability remain the caller's responsibility. The runtime returns
the original value with its accepted receipt only after confirmed completion.

If completion returns an error, retain its exact envelope. After a lost reply,
look up the commit and compare the whole envelope, or replay that same envelope;
do not run the body again to recover a receipt. A panic, crash or preparation
error is not an accepted failure or proof that an external effect stopped. This
entry leaves such attempts for lease recovery under their submitted loss policies.
Worker error debug output names the failed phase, not the encoder or driver
payload. Code that explicitly inspects typed causes must handle them as private.

This bounded entry does not replace the legacy driver or provide scheduling,
renewal, remote/process supervision, artifact publication, worker policy checks, or
protected external admission. Use it only for eligible, prebound ordinary work.

## SQLite process fixture

Run `cargo test -p flow-runtime --test native_worker_sqlite --locked` with the
native SQLite store present. Each child opens the coordination database itself.
The fixture releases both same-task contenders from a start gate, then checks
that the loser is denied while the winner is still in its body. In a separate
case, a joining worker accepts its own task while the first body remains paused.
The catalog fixture starts a fresh worker without a task ID after exact-cut
planning and verifies that it discovers and completes the planned invocation.
Discovery follows bounded candidate continuations even when a page contains no
eligible task. A finished sweep restarts from the beginning on subsequent polls.
The scoped cancellation fixture leaves a paused worker alive, then lets it
return and verifies that the cancelled attempt cannot publish an outcome.
A third case kills both a hold-policy worker and a retry-safe worker. A fresh
connection discovers expired dispatches without knowing their keys, preserves
the hold, and returns the retry-safe task to ready. A replacement process
discovers and completes that task. A separate paused body returns after takeover
and is rejected as stale. Release gates and observed backend transitions are
the oracles, not fixed timing assumptions.

The replay case discards the receipt and checks lookup, exact replay, and changed
payload rejection on another connection. It does not inject a SQLite I/O fault;
the runtime's unit tests separately script lost acknowledgement. Those runtime
tests do not demonstrate PostgreSQL, the CLI, or arbitrary external effect safety.

## R32-P03: SQLite managed-object runner loss at commit

The native managed-result fixture runs one body in a separate process, stages
its JSON return in the local CAS, and submits the fenced envelope through
`complete_local_bundle`. A fresh reader at SQLite's pre-commit hook sees no
receipt, bundle, or deliverable outcome. That miss is inconclusive: the
original transaction is still live. After release, the WAL hook exits the
runner after commit but before completion returns a receipt. A new read-only
connection resolves the original operation key, compares the full receipt and
canonical bundle, and verifies the exact CAS bytes. Explicit replay of that
same envelope returns the same receipt; no body is dispatched and no attempt
or outbox entry is added. This is not permission to redispatch when lookup
returns nothing.

The same fixture can drive the unmodified source-built `flow-local inspect`
against both cuts: pending before commit, the exact object reference and codec
after process loss, with database and WAL bytes unchanged by inspection. Use a
fresh, private absolute scratch directory:

```sh
export CARGO_TARGET_DIR="$scratch/target"
export RUSTFLOW_TEST_P03_FLOW_LOCAL="$CARGO_TARGET_DIR/debug/flow-local"
cargo test --offline --locked -j1 -p flow-store -p flow-cli --lib \
  --test local_preview_native native_managed_completion_survives_process_loss_at_wal_commit
```

Without the CLI variable, the native test can run with `-p flow-store --lib`
alone. This covers one ordinary local managed return and one SQLite process
failure, not a killed stock Python/CLI dispatcher, a wheel install, storage
power loss, PostgreSQL, or grouped acceptance.

## Bounded PostgreSQL scalar acceptance prerequisite

The native owned Unix-socket adapter has separate claim, renewal and
acceptance sessions. A worker can retain those same physical sessions across
acknowledged attempts; it does not dial a new renewal session for each task.
Reserve and attach all three before issuing a claim. A timed-out startup or
command retires that session locally and retains its capacity charge. It does
not confirm PostgreSQL backend exit or rollback and does not supply a
replacement start. An independent exact readback needs its own provisioned
capacity. A readback miss is inconclusive. This local reservation accounts
for starts within one worker cohort. It is not a PostgreSQL cluster-wide
connection pool or a certificate of cleanup across process restarts.

The focused source test uses the normal lease supervisor and a subprocess
return to extend a native claim. It reuses the reserved sessions for multiple
attempts and verifies exact scalar predecessor metadata and the native retry
budget. It separately checks a cancelled fence, then delivers a real
PostgreSQL COMMIT CommandComplete while withholding the idle ReadyForQuery.
The original call returns unacknowledged, its owner cannot send another
command, and the preattached read-only decision resolves only the exact
original completion and canonical bundle. The test does not exercise public
run/resume or execute the dependent task body.

With a fresh dedicated PostgreSQL 16 Unix-socket database and a private Cargo
target, run:

```sh
export RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR=/absolute/path/to/socket-directory
export RUSTFLOW_TEST_POSTGRES_SCALAR_DATABASE=fresh_fixture_db
cargo test --offline --locked -j2 -p flow-cli --bin flow-local \
  runner::lease::postgres::tests::reuses_reserved_owners_for_scalar_attempts_and_resolves_only_exact_ack \
  -- --ignored --exact
```

The stock dedicated Unix-socket scalar route uses these owners through the
ordinary worker loop. It bounds launch/verification, worker registration,
readiness, expiry recovery, predecessor reads, retry, acceptance, readback, and
final status. Its installed fixture waits beyond a real initial lease,
withholds idle ReadyForQuery after separate committed renewal and acceptance
commands, and checks refusal before claim when PostgreSQL cannot admit all
required connections:

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/postgres_preview.py \
  /absolute/path/to/exact-source-preview.whl --renewal --image postgres:16.4
```

The fixture verifies two local workers, exact `False`/`None` handoff and a
fresh resume that keeps the original acceptance after the timed-out worker
retired. This is a trusted dedicated database on one Linux host.
