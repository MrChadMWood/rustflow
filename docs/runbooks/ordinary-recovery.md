# Recover an ordinary local database

Use the installed Linux preview with SQLite or PostgreSQL 16 over a trusted
local Unix socket. Recovery covers unconfigured scalar/control DAGs, linked
targets and bounded local artifacts. Settled configured SQLite JSON graphs
support passive copy and validation. Remote workers, S3, high availability
and protected-operation reconciliation are outside this runbook.

Choose one authoritative destination. Keep the source fenced, stop its runner
and isolate any old workers. Deactivation fences database writes; it does not
prove that a task process stopped or that an external effect did not happen.
Do not activate multiple copies or run two recovery operators concurrently.

## Resume after ordinary runner loss

Use `flow inspect --db run.sqlite` to read the retained run. Resume with the
original source and database: `flow resume dag.py --db run.sqlite`. Accepted
tasks keep their original results. By default an interrupted dispatch becomes
held after its lease expires; a fresh runner can still run eligible independent
tasks.

For an unconfigured scalar Python DAG on SQLite, an author can explicitly permit
a task to run again after losing a dispatched attempt:

```python
from flow_sdk.local import task


@task
def extract():
    return -7


@task(inputs={"value": "extract"}, loss_policy="retry_safe")
def normalize(value):
    return abs(value)
```

Choose this only when another execution is safe even if the old process already
acted or is still running. Expiry fences the old attempt's acceptance; it does
not stop its process or roll back effects. The resumed task uses a fresh attempt
of the same invocation. Return types do not determine repeat safety.

This declaration does not enable retries for a classified failure and cannot
be combined with `retry` or `deadline_at_ms` on the same task. It does not
authorize selected reexecution, replay of a prepared acceptance, or recovery
of an uncertain protected destination apply. Plans using assets, managed
output codecs, artifacts, configured placement, `all_done`, deferral, or
PostgreSQL are outside this option. YAML has no corresponding declaration.
The opt-in covers resuming the original database after runner loss; copy and
restore with the opt-in are outside this journey.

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

### Passive copy of configured SQLite JSON

For a stock Python graph with configured placement and built-in JSON v1,
every invocation must have a terminal accepted receipt. Stop the runner
before fencing the source. A live or uncertain attempt, waiting retry, or
queued task makes this recovery route refuse. Completed retry history is
retained, including its original eligibility and attempt identities.

```sh
flow recovery-status --db original.sqlite
flow recovery-deactivate --db original.sqlite --expect-incarnation "$old"
flow recovery-copy --db original.sqlite --target-db retained.sqlite \
  --expect-incarnation "$old" --artifact-root /absolute/private/cas
flow recovery-validate --db retained.sqlite --expect-incarnation "$old" \
  --artifact-root /absolute/private/cas
flow inspect --db retained.sqlite
```

Status and deactivation validate metadata without the CAS. Copy and validation
check accepted JSON bytes against the pinned codec and artifact references.
A missing or corrupt object prevents publication. The copied database retains
the original incarnation and placement history and stays inactive;
`recovery-activate` refuses it. The CAS is retained separately.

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
python3 -B tests/installed/ordinary_placed_json_recovery.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_renewal.py /absolute/path/to/preview.whl --retry-safe-loss
```

The PostgreSQL journey uses a disposable socket-only server with persistent
container storage. It abruptly stops and reopens that server after loading the
inactive copy. This exercises process-loss recovery, not storage-device loss
or failover to another host.
