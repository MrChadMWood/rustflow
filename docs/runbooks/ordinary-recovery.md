# Recover an ordinary local database

Use the installed Linux preview with SQLite or PostgreSQL 16 over a trusted
local Unix socket. Recovery covers unconfigured scalar/control DAGs, linked
targets and bounded local artifacts. It does not cover configured placement,
remote workers, S3, high availability or protected-operation reconciliation.

Choose one authoritative destination. Keep the source fenced, stop its runner
and isolate any old workers. Deactivation fences database writes; it does not
prove that a task process stopped or that an external effect did not happen.
Do not activate multiple copies or run two recovery operators concurrently.

## SQLite

Use private paths on persistent local storage. Stop the runner and keep the
source WAL with the database; do not copy its main file by hand.

```sh
flow recovery-status --db original.sqlite
# Set old to the incarnation in the status report.
flow recovery-deactivate --db original.sqlite --expect-incarnation "$old"
flow recovery-copy --db original.sqlite --target-db recovered.sqlite \
  --expect-incarnation "$old"
flow recovery-validate --db recovered.sqlite --expect-incarnation "$old"
flow recovery-activate --db recovered.sqlite --expect-incarnation "$old"
flow recovery-status --db recovered.sqlite
```

## PostgreSQL

Keep the source DSN selected while running `recovery-status` and
`recovery-deactivate` with `--postgres`. Record the inactive incarnation. Use
PostgreSQL's `pg_dump` and `pg_restore` to transfer the inactive database into a
separate, empty, dedicated database isolated from runners. Manage the dump as
private data. Check the source and destination names explicitly; the recovery
commands act on the selected DSN, not a guessed copy. Point the DSN at the
isolated destination before these commands:

```sh
flow recovery-status --postgres
flow recovery-validate --postgres --expect-incarnation "$old"
flow recovery-activate --postgres --expect-incarnation "$old"
flow recovery-status --postgres
```

The destination must already be inactive. Do not expose it to workers until
validation and activation succeed. Leave the original database inactive.

## Artifacts and continuation

When the run opted in to local bytes, add `--artifact-root /absolute/private/cas`
to `recovery-copy`, `recovery-validate` and `recovery-activate` as applicable.
Provide the trusted, persistent managed namespace with the exact referenced
bytes, and do not modify or collect from it during recovery. The database copy
does not copy the artifact store. A missing or corrupt required object prevents
activation; recovery does not run a producer or substitute new bytes.

Activation revalidates the inactive history and returns a fresh incarnation.
It preserves accepted receipts and existing holds, and fences outstanding
attempts rather than granting them again. Inspect the activated destination
before continuing. Use the exact DAG source with `flow resume`, or
`flow resume-linked` with any exact repair source pinned by the linked target.
Reuse the artifact root when applicable. If an operation returns no usable
acknowledgement, check `recovery-status` on the affected database before deciding
what to do; do not automatically retry activation.

SDK methods use the same operations: `recovery_status`, `recovery_deactivate`,
`recovery_copy`, `recovery_validate` and `recovery_activate` in `flow_sdk.local`.

## Verify an installed wheel

Run both journeys with the CPython version matching the wheel:

```sh
python3 -B tests/installed/ordinary_recovery.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_recovery.py /absolute/path/to/preview.whl --postgres
```

The PostgreSQL journey uses a disposable socket-only server with persistent
container storage. It abruptly stops and reopens that server after loading the
inactive copy. This exercises process-loss recovery, not storage-device loss
or failover to another host.
