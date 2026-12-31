# Materialize assets

Store bounded bytes and materialize declared assets with `rflow materialize`. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

`rflow run` and `rflow materialize` without `--artifact-root`,
`--completed-empty`, `--empty-asset` or `--yaml` run on the execution engine,
which records every declared asset with its task's accepted success; see
[recording assets](local-asset-records.md#record-declared-assets-in-a-run) and
[materializing selected assets](local-asset-records.md#materialize-selected-assets).
The `rflow materialize` forms on this page are the older materialization
command, with its own report and limits; on the engine, `EMPTY` or
`COMPLETED_EMPTY` as an asset's value records it as empty.

## Bounded local bytes on SQLite

Opt in with `--artifact-root PATH` (SDK `artifact_root=...`). Use a trusted,
pre-provisioned absolute directory owned by the invoking user with mode `0700`
on persistent local storage. `rflow run` prepares a managed namespace inside
that root. Keep it stable and do not change or collect its content behind
RustFlow. Tasks can return Python `bytes` up to 2 KiB, including empty bytes.
Consumers receive the exact verified bytes, not a filesystem path. Scalars
keep their existing behavior.

```sh
rflow run dag.py --db run.sqlite --artifact-root /absolute/private/cas
rflow inspect --db run.sqlite
```

For a bytes return, the task report has `artifact` instead of `value`. The
reference contains no root path or payload. Inspection does not open the CAS
or attest current availability. The [local PostgreSQL preview](postgres-preview.md#use-bounded-local-byte-artifacts)
supports the same opt-in with the bytes stored on the runner host. Without
opt-in, bytes are not an accepted result. Do not put secrets in returned values.

## Record completed-empty coverage

If a task intentionally produces no data for one unpartitioned asset, return
the explicit `COMPLETED_EMPTY` marker from a standalone no-input task with one
declared key:

```python
from rflow.local import task, COMPLETED_EMPTY

@task(assets=["sales:daily/totals"])
def totals():
    return COMPLETED_EMPTY
```

Run against a fresh SQLite path or a [precreated empty PostgreSQL database on a
trusted local Unix socket](postgres-preview.md#record-completed-empty-coverage).
Omit `--artifact-root` and asset selections. For SQLite:

```sh
rflow local materialize totals.py --db empty.sqlite --completed-empty
rflow inspect-materialization sales:daily/totals --db empty.sqlite
```

The SDK equivalents are `local.materialize(source, db, completed_empty=True)`
and `local.inspect_materialization("sales:daily/totals", db)`; on PostgreSQL,
replace `db` with `postgres=True` in each call. Success reports
`status: "succeeded"` with `completed_empty: {"commit": ...}` instead of
materialization evidence. The native commit records coverage for the exact
declared key without creating an artifact. Inspection can read it after reopening
the database, without the source, a worker, or an artifact store.

`None`, bytes (even `b""`), and task exceptions are failures in this mode and
record no coverage. `rflow run` still accepts `None`, and byte
materialization can still publish `b""` as a zero-byte artifact.
Completed-empty mode does not support an artifact store, multiple
outputs or tasks, selection, retries, continuation or restore,
dependencies, partitions, checks, logical versions, historical asset
satisfaction, distributed storage, or protected operations.
If a worker is lost or an acknowledgement is missing, inspect the same database.
A hold does not prove that the task stopped or authorize another attempt.

## Materialize one asset and record completed-empty coverage for its sibling

On SQLite and [trusted local PostgreSQL](postgres-preview.md#materialize-one-asset-and-record-completed-empty-coverage-for-its-sibling),
one standalone task can declare exactly two unpartitioned keys and commit
both outputs together. Explicitly pin which key must return the
`COMPLETED_EMPTY` marker. Return an exact dict containing both keys, with up to
2 KiB of bytes for the other key. `b""` is a zero-byte artifact, not a marker.

```python
from rflow.local import task, COMPLETED_EMPTY

@task(assets=["sales:daily/totals", "sales:daily/adjustments"])
def daily():
    return {"sales:daily/totals": b"42\n", "sales:daily/adjustments": COMPLETED_EMPTY}
```

Save this as `daily.py`. Use a fresh SQLite path and an existing private local
artifact store at an absolute path:

```sh
rflow local materialize daily.py --db mixed.sqlite \
  --artifact-root /absolute/path/to/private-store --empty-asset sales:daily/adjustments
rflow inspect-materialization sales:daily/totals --db mixed.sqlite
rflow inspect-materialization sales:daily/adjustments --db mixed.sqlite
```

In the SDK, use `local.materialize(source, db, artifact_root=root,
empty_asset="sales:daily/adjustments")`. For PostgreSQL, omit `db` and pass
`postgres=True` for the configured dedicated database. Success reports
`mixed_outputs` with one entry in `materialized` (materialization ID, commit
and artifact reference) and one in `completed_empty` (only the same commit).
Both inspections return
the same batch with the requested key as `asset`. Inspection does not need the
source, a worker, or the store and does not verify current byte availability.

Wrong keys or values, oversize bytes, and task exceptions publish
neither output. Atomic publication does not roll back user code's side effects.
If the worker is lost or a report is missing, inspect the same database; a
hold on both keys does not authorize another attempt. This mode does not
support `--asset`, `--completed-empty`, `--dry-run`, subsettable producers,
other tasks, dependencies, retries,
continuation or restore, partitions, checks, logical versions, historical
asset satisfaction, distributed storage, or protected operations.

## Materialize declared assets from one task

For one unpartitioned asset, use a source file with one no-input task and one
declared key. For example:

```python
from rflow.local import task

@task(assets=["sales:daily/totals"])
def totals():
    return b"total=12\n"
```

```sh
rflow materialize totals.py --db totals.sqlite --artifact-root /absolute/private/cas
rflow inspect-materialization sales:daily/totals --db totals.sqlite
```

For PostgreSQL 16, configure `RUSTFLOW_POSTGRES_DSN` for a precreated, empty, dedicated
database over a [trusted Unix socket](postgres-preview.md#install-run-and-inspect).
Use the same database for inspection:

```sh
rflow materialize totals.py --postgres --artifact-root /absolute/private/cas
rflow inspect-materialization sales:daily/totals --postgres
```

The SDK equivalents are `local.materialize(source, db, artifact_root=...)`
and `local.inspect_materialization(asset, db)`. For PostgreSQL, omit `db`
and pass `postgres=True` to either call. `materialize` needs a fresh database
and the same trusted, persistent storage on the runner host as bounded local bytes.
Without `--asset`, one declared key requires a `bytes` return, including empty
bytes. For two to four declared keys, return a dictionary with every exact key
and a `bytes` value for each. The total payload must not exceed 2 KiB. For example:

```python
@task(assets=["sales:daily/totals", "sales:daily/audit"])
def totals():
    return {"sales:daily/totals": b"total=12\n", "sales:daily/audit": b"rows=4\n"}
```

The all-required native claim reserves all declared assets in that database,
then accepts all verified references with one receipt and one outbox record. A missing,
extra, invalid, or oversized output publishes no sibling. The same declaration under `rflow run` (or
`rflow materialize` without an artifact root) records the assets on the
execution engine
([record declared assets in a run](local-asset-records.md#record-declared-assets-in-a-run)).

Inspect reports the accepted materialization ID, receipt commit, and exact
artifact reference without loading the source or attesting current byte
availability. For multiple outputs, inspecting by any declared key returns
the same complete `materializations` map, with the requested key in `asset`.
A failed or uncertain attempt does not materialize any of the assets.
On either local backend, a no-input producer can also yield provisional bytes:

```python
@task(assets=["sales:daily/totals", "sales:daily/audit"], semantic_yield="bytes_v1")
def totals():
    yield "sales:daily/totals", b"total=12\n"
    yield "sales:daily/audit", b"rows=4\n"
```

The same `rflow materialize` command publishes the batch only after normal
exhaustion. Every declared key must occur once and the same 2 KiB total
budget applies. A raise, missing key, or malformed record accepts no
materialization. Effects already performed by the task are still visible.
This mode requires an all-required batch; selected and completed-empty
materializations use terminal returns.
Loss or expiry does not prove that task code stopped. If acknowledgement is
missing, inspect the same database instead of automatically starting over.
Separate databases do not share write exclusion.

On SQLite and local PostgreSQL 16, the same command can run one to three
tasks after the producer. Connect them using control-only `after` edges:

```python
@task(after=["totals"])
def notify():
    return False  # Still a success.
```

The materializing task must be the only task that declares assets. On either
backend it can be the root or depend directly on one
prerequisite, with up to two tasks after the producer. The
prerequisite is the sole root. The producer cannot claim or reserve assets until
that prerequisite has a successful native receipt. A known prerequisite failure
leaves the producer `pending` with no evidence and its descendants `blocked`.
If the prerequisite is lost, there is no authoritative execution report;
passive inspection still shows the unclaimed producer as `pending`.

The preview runs one worker and allows
followers to return `None`, booleans, or signed 64-bit integers. A follower is
eligible only after every predecessor has a successful native receipt. If the
producer fails or is lost before acceptance, no follower runs. A follower's
failure does not undo the accepted publication or block independent siblings
whose own predecessors succeeded.

On either backend, a producer with one to four assets can receive its sole
prerequisite’s scalar result using `inputs={"value": "prepare"}` instead of
`after=["prepare"]`. Declare the matching `value` parameter on the producer.
RustFlow reads the exact committed `None`, boolean, or signed 64-bit integer
from the receipt selected by native admission. It does not dispatch the producer
if that evidence is unavailable or inconsistent. The same complete-map and 2 KiB
aggregate bounds apply when a producer uses the scalar to materialize multiple
assets. On either backend that data edge also accepts a prerequisite returning
up to 2 KiB of `bytes`, including empty bytes. This input limit is independent
of the producer's 2 KiB aggregate output limit. Before starting the producer
body, RustFlow verifies the exact
local artifact against the reference in the admitted prerequisite receipt.
If the input is missing or corrupt, the command stops without publishing and
passive inspection reports the producer held. The prerequisite's `downstream`
success entry contains an `artifact` reference instead of `value`; it does
not contain the bytes. Both backends also support two named inputs from two
distinct roots, for example
`inputs={"left": "prepare_left", "right": "prepare_right"}`. Each root must
return a scalar, not bytes. The producer cannot also declare `after`, and at
most one control-only follower may name the producer in `after` (along with
either or both roots). Both roots must have committed success receipts before the
producer can be claimed or reserve assets. A known failure does not stop the
other independent root, but leaves the producer pending without publication.

On a fresh SQLite or dedicated socket-only PostgreSQL database, one required
asset can also be produced after **two dependent scalar tasks**. Bind the middle
task to the first task and the materializer to the middle task using named `inputs`:

```python
@task
def raw():
    return 12

@task(inputs={"rows": "raw"})
def prepare(rows):
    return rows + 1

@task(inputs={"rows": "prepare"}, assets=["sales:daily/totals"])
def totals(rows):
    return f"total={rows}\n".encode()
```

This three-task shape allows no extra tasks, `after` edges, retries, or byte
inputs. Failure or uncertain loss of either prerequisite leaves the producer
pending without an attempt or asset reservation. On success,
`inspect-materialization` reports `supplied_inputs` with the two named edges
and their original task, attempt and commit pins. This read needs only the
database; the source files and artifact store can be offline. It shows which
values were supplied, without claiming that task code read them or deriving
lineage from matching artifact bytes.

For a multi-task run, the report contains `version`, `producer` (the
same report as for a single task), and `downstream` (a map of all
tasks, including any prerequisites, to `succeeded` with a `value`,
`failed`, or `blocked`). A known incomplete DAG
exits with status 1; the SDK raises `LocalRunIncomplete` with this report.
After an uncertain outcome, `inspect-materialization` can read retained producer
evidence but does not report follower status.

If the local artifact store fails to stage a producer output, `rflow materialize`
exits with status 2, reports the staging failure on stderr, and emits no
completion report. The SDK raises `LocalCommandError` with the same diagnostic.
Earlier blobs may already exist, but no output in that batch reaches native
acceptance. The original reservation remains in force. Inspect the original
asset state; the diagnostic does not prove the producer had no effects or
authorize another attempt. On stock SQLite, `inspect-materialization` on a
requested key can also show `staging_observation` for an unresolved multi-output
producer. Its `kind` is `cas_staging_install_error`, with the original
deployment, invocation, worker, attempt and epoch under `fence`. This means the
local CAS install returned an error and that observation was recorded under
the still-live original fence. It does not change the producer's status, publish
coverage, or say which bytes or effects exist. If the observation is missing
after worker loss, fence loss or an unavailable recording, inspection does not
infer the cause. This read needs neither source nor the artifact store.
PostgreSQL retains the original command-only staging diagnostic.

### Retry one classified staging failure

A standalone all-required producer of two to four assets can declare one
fixed staging retry on either backend:

```python
@task(assets=["sales:daily/a", "sales:daily/b"], retry={"delay_ms": 250})
def batch():
    return {"sales:daily/a": b"a", "sales:daily/b": b"b"}
```

The policy is pinned in the native invocation at submission. Other
materialization shapes, `max_retries`, `backoff`, prerequisites, followers
and `semantic_yield` are refused before any store setup. Only an error from
the runner's local CAS install of the returned bytes, recorded while the
original fence is still live, spends the retry. That attempt ends with its
retained failure history (on SQLite also the `staging_observation` of that
attempt) and the producer reports `retry_waiting`. The runner then waits for
the delay; only a native claim after it can start a new attempt with a new
fence, its own renewed lease, and the original output reservation. The new
attempt runs the producer again, so its effects can repeat, and stages every
output again. The first fence can no longer publish.

A definitive producer failure or invalid output is accepted as a failure
without a retry. A lost lease or unconfirmed outcome in either attempt is
held as usual and never retried. If the retry's staging also fails, the
command reports the usual staging diagnostic and the second attempt keeps
the original reservation in flight, as above.
