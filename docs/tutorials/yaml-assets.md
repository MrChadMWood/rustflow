# Build an asset pipeline in YAML

Declare a small sales pipeline in YAML, publish two assets with a data-quality
check, take a raw snapshot as a third asset, and browse all of them in a static
catalog. The task code is plain Python functions with no RustFlow decorators;
the YAML files say how they connect and what they produce. This tutorial uses
SQLite and local artifact files. It needs no server.

## Before you start

[Install](../get-started/install.md) the Alpha Preview into a virtual
environment and activate it. Work in a fresh directory outside the source
checkout, on persistent local storage:

```sh
work=$(mktemp -d "$HOME/rustflow-sales.XXXXXX")
cd "$work"
rflow --version
```

## Write the project

Save the input data as `sales.csv`:

```text title="sales.csv"
--8<-- "examples/tutorials/yaml-assets/sales.csv"
```

Save the task code as `tasks.py`:

```python title="tasks.py"
--8<-- "examples/tutorials/yaml-assets/tasks.py"
```

Save the pipeline as `pipeline.yaml`:

```yaml title="pipeline.yaml"
--8<-- "examples/tutorials/yaml-assets/pipeline.yaml"
```

All four files, including `snapshot.yaml` below, are in the repository under
`examples/tutorials/yaml-assets/`.

`read_sales` returns a list of rows; `output_codec: json` tells RustFlow to store
that list and pass it to `publish_totals` as its `sales` argument.
`publish_totals` declares two assets with `record_assets` and returns bytes for
each key. It also reports the `has_regions` check, which the YAML attaches to
`sales:totals/by_region`.

## Look at the plan

RustFlow reads both files without importing `tasks.py` or running anything:

```sh
rflow list tasks.py --yaml pipeline.yaml
rflow plan tasks.py --yaml pipeline.yaml
```

Both print the two tasks and the binding between them:

```text
DAG: 2 tasks
  publish_totals: sales <- read_sales.result
  read_sales
```

Ask the runner whether it would accept the request, still without running it:

```sh
rflow run tasks.py --yaml pipeline.yaml --db sales.sqlite --artifact-root "$PWD/artifacts" --check
```

It prints `{"version":1,"ok":true,"diagnostics":[]}` and exits with status 0.
A request the runner cannot honour is refused here with a diagnostic code, and
`--check` exits with status 1. For example, adding
`--max-attempts 1` reports `RECORD_ASSETS_REQUEST_SCOPE`: a task that records
assets cannot yet be combined with an attempt limit. The
[diagnostics reference](../reference/diagnostics.md) explains each code.

## Run the pipeline

Create a private artifact directory and run:

```sh
mkdir -m 700 artifacts
rflow run tasks.py --yaml pipeline.yaml --db sales.sqlite --artifact-root "$PWD/artifacts"
```

Both tasks succeed. The JSON report lists, under `publish_totals.assets`, one
materialization for each declared key, with the exact stored artifact: 40 bytes
of per-region totals and 5 bytes for the overall total, `4000`. The check
appears with the asset it covers:

```json
"checks": {"has_regions": {"severity": "error", "verdict": "pass"}}
```

A check verdict is recorded, not enforced: a failing check does not fail the
task. Inspection reads the same report from the database alone, so it works
even after `tasks.py` and `pipeline.yaml` change or move:

```sh
rflow inspect --db sales.sqlite
```

## Snapshot the raw input as an asset

The asset manifest form names an asset for one task's `result` with a namespace
and a path. Save it as `snapshot.yaml`:

```yaml title="snapshot.yaml"
--8<-- "examples/tutorials/yaml-assets/snapshot.yaml"
```

Validate it, then materialize the asset into its own database. `snapshot` in
`tasks.py` returns the bytes of `sales.csv`:

```sh
rflow validate-asset-yaml snapshot.yaml
rflow materialize tasks.py --yaml snapshot.yaml --db snapshot.sqlite --artifact-root "$PWD/artifacts"
rflow inspect-materialization sales:raw/daily --db snapshot.sqlite
```

Validation prints the parsed manifest with `"status":"ASSET_MANIFEST_VALIDATED"`.
Materialize and inspect print the same report: status `succeeded`, a
materialization ID and a 106-byte artifact. This route materializes one task
with no inputs and up to 2 KiB of output. The
[`rflow materialize` reference](../reference/cli/materialize.md) lists its
options.

## Browse the catalog

Export both databases into one static catalog:

```sh
mkdir -m 700 catalog
rflow catalog export-workspace "$PWD/catalog" sales.sqlite snapshot.sqlite
```

The command prints a summary with `"sources":2`. The `catalog` directory now
holds a web app and the exported runs, tasks, assets, materializations and
check results. Assets appear under their YAML keys (`sales:totals/by_region`,
`sales:raw/daily`) and the check as `has_regions` with severity `error`, so
searching for `sales` finds them. Serve it on your own machine and open `http://127.0.0.1:8000/`:

```sh
python -m http.server --bind 127.0.0.1 --directory catalog 8000
```

Press Ctrl+C to stop the server. The catalog needs no RustFlow process, no
database and none of your code.

![The static catalog showing a run beside its attempts](../screenshots/catalog-run-detail.png)

## Next steps

- Read the [YAML guide](../runbooks/yaml-dag.md) for retries, `after`
  dependencies, generated fragments and more.
- Split an asset by day, region or customer with
  [partitions](../runbooks/partitions.md): `partitions: daily` on an asset.
- Learn the vocabulary in [Concepts](../get-started/concepts.md).
- Write the same tasks in Python with `@task` in the
  [first tutorial](first-workflow.md).
