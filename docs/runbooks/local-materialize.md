# Materialize assets

Materialize declared assets with `rflow materialize`. Install the preview and
run a first DAG with the [local workflow guide](local-preview.md).

`rflow materialize` is a run of the plan on the execution engine, the same
as `rflow run`: every task that declares assets records them with its
accepted success (see
[recording assets](local-asset-records.md#record-declared-assets-in-a-run)).
It takes the run's backend and storage options (`--db PATH` or `--postgres`,
`--artifact-root`, `--object-store`, `--trust-codecs`) and its partition
selection (`--partition`, `--partitions`). The report is the engine run
report; `rflow inspect-materialization KEY` reads an asset's newest
materialization.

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

## Materialize every declared asset

```python
from rflow.local import task, EMPTY

@task(assets=["sales:daily/totals", "sales:daily/adjustments"])
def daily():
    return {"sales:daily/totals": 42, "sales:daily/adjustments": EMPTY}
```

```sh
rflow materialize daily.py --db daily.sqlite
rflow inspect-materialization sales:daily/totals --db daily.sqlite
```

A task that declares one key returns its value; a task that declares
several returns a dictionary with exactly those keys. A value is any value
of the task's codec, and `EMPTY` (or `COMPLETED_EMPTY`) records the key as
intentionally empty, with `empty` coverage and no value. Values above the
inline limit are kept in the artifact root or object store the run names. A
task that yields `(key, value)` pairs (`semantic_yield="bytes_v1"`) records
them after the body finishes normally.

The SDK equivalent is `local.materialize("daily.py", "daily.sqlite")`; on
PostgreSQL pass `postgres=True` instead of the path. A run in which a task
did not succeed exits with status 1, and the SDK raises
`LocalRunIncomplete` with the report.

## Materialize selected assets

Repeat `--asset KEY` to run only the producers of those keys and every task
they need; the rest are skipped. See
[materializing selected assets](local-asset-records.md#materialize-selected-assets)
for subsettable producers, `--dry-run` and the matching `rflow rerun
--asset KEY`.

## Materialize from an asset manifest

`--yaml ASSETS.yaml` names an AssetWorkflow manifest that declares one
required, unpartitioned `result` asset of one no-input function of the
source file. The manifest's producer is lowered onto the execution engine
like a [YAML DAG](../guides/author/yaml.md) producer, and the run records its asset:

```sh
rflow materialize tasks.py --yaml assets.yaml --db assets.sqlite
```

A manifest with conflicting fragments is refused before any store or
worker is set up.
