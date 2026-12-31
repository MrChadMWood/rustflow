# Record, restore and select assets

Record declared assets during a run, restore missing bytes and select declared keys. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Record declared assets in a run

To record asset outputs from tasks of a DAG, declare the task's `assets`:
`rflow run` runs the plan on the execution engine, which records every
declared asset with the task's accepted success (`record_assets=True` is
accepted and restates it). The same plan can pass Python objects between
other tasks:

```python
from rflow.local import AssetResult, task

@task(output_codec="json")
def load():
    return {"rows": [3, 4, 5], "label": "daily"}

@task(
    inputs={"table": "load"},
    assets=["sales:daily/totals", "sales:daily/summary"],
    checks={
        "positive": "sales:daily/totals",
        "labelled": {"asset": "sales:daily/summary", "severity": "warn"},
    },
)
def publish(table):
    total = sum(table["rows"])
    return AssetResult(
        {"sales:daily/totals": f"total={total}\n".encode(),
         "sales:daily/summary": table["label"].encode()},
        checks={"positive": total > 0},
    )

@task(assets=["sales:region/east", "sales:region/west"], subsettable=True)
def regions():
    return {"sales:region/east": b"east=7\n"}

@task(after=["publish", "regions"])
def notify():
    return True
```

```sh
rflow run dag.py --db dag.sqlite
rflow run dag.py --postgres
```

### On the execution engine

The plan runs on the execution engine on SQLite or PostgreSQL, with or
without `--artifact-root` (which only names where large values are
stored). Every run on a project target (`rflow run --target T`, `rflow
deploy submit`, schedules and sensors) is an engine run, so a report task of
a scheduled flow can declare its asset and checks with severities as above.

Each declared key is one output of the task, stored like any other
value, so its value can be anything the default codec stores, not only
bytes. Return an `AssetResult`, a dictionary with exactly the declared keys,
or (one key) the value itself; `EMPTY` (or `COMPLETED_EMPTY`) as a key's
value records the asset as intentionally empty. A `subsettable=True` task
(two or more keys) returns any nonempty subset of them and leaves the rest
unfilled. A generator body declared `semantic_yield="bytes_v1"` yields
`(key, value)` pairs instead, each key once, and they are recorded only when
it returns normally. The engine records each key's
materialization and every declared check's verdict (`pass`, `fail`,
`error`, or `not_run` when nothing was reported) in the transaction that
accepts the task's success; a verdict never fails the task. The
[workspace catalog](local-catalogs.md#browse-several-runs-partitions-and-lineage-in-one-catalog)
shows each asset's materializations, newest first, its check results and
its status, and `rflow catalog openlineage-engine` names each materialized
asset as an output of the task's `COMPLETE` event, with its version, size
and the evaluated checks as data quality assertions. The current
materialization of each asset keeps its value under value retention; an
older one follows the value rules.

`rflow inspect --run-id RUN` (and `rflow deploy inspect` on a project
target) shows them under each recording task's `materializations`: per
asset key its slot, size, digest, acceptance time and `checks`, each check
with its `verdict` and `severity`. `rflow inspect-materialization ASSET
--db PATH` reads the newest materialization of one asset in the deployment,
whichever run recorded it: its `run`, `task`, `commit`, its `checks` and,
for a small plain value, the `value` itself. It exits `1`, with
`"materialization": null`, when the asset has none:

```sh
rflow inspect-materialization sales:daily/totals --db dag.sqlite
```

These reads are passive: they read the deployment's records and need no
catalog export. For every materialization of an asset across runs, with
each one's check verdicts, export the
[workspace catalog](local-catalogs.md#browse-several-runs-partitions-and-lineage-in-one-catalog).

Each recording task pins its own output contract at submission: every
declared key is a declared write, and every key is required unless the task
is `subsettable=True`. One task declares at most 16 keys and 16 checks.

Name checks over declared keys with `checks`; severity is `error` unless
declared `warn`. Report each verdict as `True` (pass), `False` (fail) or
`"error"` (could not be evaluated). A declared check over a produced key
that reports nothing is recorded as `not_run`, never as passing. Verdicts
never fail the task. One native transaction accepts the task's outcome, its
materializations and the check results, which name the materializations of
that same commit. A missing required key, an empty subset, an unknown check or
a verdict over an unproduced key fails the attempt and records nothing.

Tasks returning objects or scalars without declaring assets record no
asset coverage. Other tasks can follow a recording task with
`after` but cannot take its (absent) return value; it can take scalar, byte or
object inputs. The [`rustflow.read/1` workspace export](local-catalogs.md#browse-several-runs-partitions-and-lineage-in-one-catalog)
includes the materializations and check results.

A recording task takes no `deadline_at_ms`, `trigger_rule`, `output_codec`,
`outputs` or `once`, and no task takes its value as an input
(`RECORDED_ASSETS_TASK`).

A recording task may declare `retry` and raise
`rflow.local.RetryTask`, for example around a network fetch, with the same
policy as any other task. Each attempt's records are its own: what a failed
or retried attempt returned is never recorded as a materialization or check
result, and only the succeeding attempt's records commit, in the same
transaction as its completion. A run that exhausts its retries records
nothing for that task.

It may also declare `loss_policy`, as any task does. Under the default
(`hold`) an attempt
lost with its worker is held for an operator, with nothing recorded. Under
`loss_policy="retry_safe"` the lost attempt is dispatched again once its
lease ends, without spending a retry: its write scopes, and for a
partitioned asset its slices, are released and requested again by the new
attempt, and the new attempt records each key (and slice) once. A late
completion of the lost attempt is refused and records nothing. Declare
`retry_safe` only when the body can safely run again from the start, for
example a fetch that rewrites the same data.

```python
from rflow.local import RetryTask, task

@task(assets=["history:raw"], retry={"delay_ms": 1000, "max_retries": 2},
      loss_policy="retry_safe")
def fetch():
    try:
        return download()
    except ConnectionError as error:
        raise RetryTask() from error
```

A plan that also uses a feature the engine does not run yet (keyed
children, monthly windows, resources or hooks) keeps an older route, which
records assets only with an artifact root and refuses the rest
(`RECORDED_ASSETS_ROUTE`); so do `rflow resume-linked` and `rflow rerun
--from-db`. An [YAML DAG](yaml-dag-details.md#record-declared-assets)
declares the same tasks with `record_assets`, `subsettable` and `checks`.

### Materialize selected assets

`rflow materialize` without `--artifact-root` runs the plan on the
execution engine like `rflow run`. Repeat `--asset KEY` to run only the
producers of those keys and every task they depend on; other tasks do not
run. A subsettable producer materializes exactly the selected keys it
declares, and its body learns them through a `requested_asset` (one key) or
`requested_assets` (sorted keys) parameter; any other producer's invocation
is indivisible and materializes all of its assets. The report is the engine
run report, and `rflow inspect-materialization` reads the records:

```sh
rflow materialize dag.py --db dag.sqlite --asset sales:region/west
rflow inspect-materialization sales:region/west --db dag.sqlite
```

A key no task declares, or a plan with partitioned assets (select those with
`rflow run --partition`), is refused with `ENGINE_ASSET_SELECTION` before
anything is written. The SDK equivalent is
`local.materialize("dag.py", "dag.sqlite", asset="sales:region/west")`
(or `assets=[...]`).

## Restore missing bytes for one materialization

On SQLite or dedicated local PostgreSQL 16, use this command for one accepted
asset from a standalone whole batch of one to four outputs, a standalone
one-of-two subset or selected pair from three or four declared outputs,
the materialized output of a standalone mixed pair, or the sole output of the closed dependent scalar
chain A → B → producer. A single native read verifies the producer receipt and
every required binding before selecting the requested key. For a subset it
verifies the original declaration and selection and the complete accepted
selected batch. An unrequested key has no repairable output. Selected siblings'
receipt evidence must be present and exact; their bytes need not be available.
For a mixed pair it verifies both coverage roles at the same
accepted commit. The completed-empty sibling has no repairable bytes, even
if the backup is empty. A real zero-byte artifact is still repairable.
For the dependent chain the read also verifies the preserved input bindings
and both original scalar receipts. You need the original trusted database
and private artifact store, plus an independent regular file containing the
exact accepted bytes of the selected output (up to 2 KiB; the batch limit
remains 2 KiB total).
Use `inspect-materialization` with the same backend selector to find the
retained commit and artifact reference even when the bytes are missing.

```sh
rflow artifact-restore-materialization sales:daily/totals /private/backup/totals.bin \
  --db totals.sqlite --artifact-root /absolute/private/cas
```

The SDK equivalent is `local.restore_materialization_artifact("sales:daily/totals",
"/private/backup/totals.bin", "totals.sqlite", artifact_root="/absolute/private/cas")`.
For PostgreSQL, configure `RUSTFLOW_POSTGRES_DSN` for the original database over a
[trusted local Unix socket](postgres-preview.md#install-run-and-inspect). Replace
`--db totals.sqlite` with `--postgres` in the CLI, or omit `db` and pass
`postgres=True` in the SDK. Select exactly one backend.

The CLI prints and the SDK returns a version-1 report with `version`, `task`,
`asset`, `commit`, and the exact retained `artifact` reference. No producer
source is needed. The command does not run tasks, make a new materialization,
or change the database. It restores only the selected object's bytes and
leaves siblings' receipts and storage entries alone.

RustFlow checks the backup's length and SHA-256 against the retained reference
before installing it. Repeating the same restore succeeds if the existing
object verifies; it does not overwrite an occupied slot. If the slot contains a
corrupt or unsafe object, arrange offline storage repair rather than replacing
it with this command. Wrong backup bytes and unknown or unaccepted keys are
refused. No backup means no restoration. An unusable acknowledgement does not
prove the object was not installed; the SDK does not retry automatically.

This is not database recovery or activation. It does not support other graph
shapes, unrequested or completed-empty slots, or distributed storage. Use
[`artifact-restore`](rerun-details.md#restore-missing-bytes-from-an-exact-backup)
instead for a task's own accepted artifact result, not a materialized asset.

## Select one declared key

For a source with exactly one task and no inputs, `after` or retry,
declare two to four unpartitioned keys and opt in with `subsettable=True`:

```python
from rflow.local import task

@task(assets=["warehouse:daily", "warehouse:monthly"], subsettable=True)
def produce(requested_asset):
    return requested_asset.encode("ascii")
```

RustFlow supplies `requested_asset`; do not declare it in `inputs`. Return
`bytes` of at most 2 KiB for that key, not a map. With an existing private CAS
directory and a fresh SQLite database, request exactly one declared key:

```sh
rflow local materialize producer.py --asset warehouse:monthly --dry-run
rflow local materialize producer.py --db subset.sqlite --artifact-root "$PWD/cas" --asset warehouse:monthly
rflow inspect-materialization warehouse:monthly --db subset.sqlite
rflow inspect-materialization warehouse:daily --db subset.sqlite
```

The `local` prefix is optional for `materialize`. The SDK equivalents are
`local.preview_materialization(source, asset=key)` and
`local.materialize(source, db, artifact_root=..., asset=key)`.
For PostgreSQL, replace `--db subset.sqlite` with `--postgres` (or omit `db`
and pass `postgres=True` in the SDK). Provision a fresh dedicated database and
use the [trusted local Unix socket](postgres-preview.md#install-run-and-inspect).

The static preview returns `version`, `task`, `declared_assets` (sorted),
`requested_assets` (one key), and `impacted_assets`. It does not execute or import
the source or touch a database or artifact store; do not pass backend or store
flags with `--dry-run`. For a producer it
shows all declared siblings as impacted, not permission to execute a subset:
omit `--asset` in that case to materialize all required keys. A subsettable
producer without an explicit selection is refused. Selected execution does not
support graphs with prerequisites or followers on either backend.

Both backends reserve only the requested key and use the same version-1 report.
It adds `selection` with `declared_assets` and `requested_assets`. On success
the requested key has one `materialization` receipt. Each unrequested sibling
has status `unrequested` with no evidence. Inspect any declared key after reopening
the database, even with the source and artifact store offline. If an execution
report is missing or unusable, inspect the retained status rather than retrying;
passive inspection does not authorize continuation or repeat.

## Select two declared keys

To publish an exact pair together, declare three or four unpartitioned keys in
one standalone `subsettable=True` task. Take only `requested_assets`, not
`requested_asset` and not a bound input. RustFlow passes a sorted list of the
two distinct selected keys. Return a `dict` with exactly those keys and `bytes`
values, totaling at most 2 KiB:

```python
from rflow.local import task

@task(assets=["warehouse:daily", "warehouse:monthly", "warehouse:annual"], subsettable=True)
def produce(requested_assets):
    return {key: key.encode("ascii") for key in requested_assets}
```

```sh
rflow materialize pair.py --asset warehouse:monthly --asset warehouse:daily --dry-run
rflow materialize pair.py --db pair.sqlite --artifact-root "$PWD/cas" \
  --asset warehouse:monthly --asset warehouse:daily
rflow inspect-materialization warehouse:daily --db pair.sqlite
rflow inspect-materialization warehouse:monthly --db pair.sqlite
rflow inspect-materialization warehouse:annual --db pair.sqlite
```

In the SDK, use `local.preview_materialization(source, assets=[key_a, key_b])`
or `local.materialize(source, db, artifact_root=..., assets=[key_a, key_b])`.
Do not combine `asset=` with `assets=`. The static preview lists only the two
selected keys as impacted and needs neither database nor CAS. The same pair
works on [trusted local PostgreSQL](postgres-preview.md#materialize-two-selected-assets)
with `--postgres` instead of `--db pair.sqlite` (or omit `db` and pass
`postgres=True` in the SDK). Single-key selection still uses a `requested_asset`
producer on either backend.

Only the selected keys are reserved. On success the execution report names the
first selected key in `asset` and records both receipts together under
`materializations` with one commit. Inspecting either selected key returns the
same complete map, with the inspected key in `asset`. Inspecting an unrequested
sibling returns `unrequested` and the selection, with no materialization
evidence. Inspection after reopening needs neither the source nor CAS. Failure
to publish either output leaves both uncredited. If the execution report is
missing or unusable, inspect rather than retrying; this is not authorization to
repeat or continue. Atomic publication does not roll back side effects of user code.

This build uses SQLite native database format 59. It does not open or migrate
older formats; use a fresh database for the new preview.

Materialization does not support general mixed DAGs, retry, resume, rerun,
partitions, checks, logical versions, shared or remote
storage, protected execution, or historical asset satisfaction. Exact backup repair
uses the [bounded materialization repair command](#restore-missing-bytes-for-one-materialization)
described above. An accepted materialization is not proof of logical data change.
