# Run and resume your first workflow

Read a small orders export, stop after RustFlow saves the rows, and finish the
report in a new runner after the CSV is gone. This tutorial uses the installed
Alpha Preview, SQLite, and local artifact files. It needs no server.

## Before you start

[Install](../get-started/install.md) RustFlow into a virtual environment and
activate it. Then work in a new directory outside the source checkout, on
persistent local storage. Create a new directory each time you start the
tutorial.

```sh
work=$(mktemp -d "$HOME/rustflow-orders.XXXXXX")
cd "$work"
flow --version
```

## Write the workflow

Save this sample export as `orders.csv`:

```text title="orders.csv"
--8<-- "examples/tutorials/first-workflow/orders.csv"
```

Save this workflow as `orders.py`:

```python title="orders.py"
--8<-- "examples/tutorials/first-workflow/orders.py"
```

Both files are in the repository under `examples/tutorials/first-workflow/`.

`inputs` binds the return value from `read_orders` to the `orders` parameter.
It also establishes execution order. Neither function opens an artifact file
or manually serializes a value: the JSON codec tells RustFlow how to store and
reopen the returned list.

## Stop after the extract, then finish the report

Create an artifact directory and let the runner perform one attempt:

```sh
mkdir -m 700 artifacts
flow run orders.py --db orders.sqlite --artifact-root "$PWD/artifacts" --max-attempts 1
```

This command deliberately exits with status `1`: `read_orders` succeeded,
and `paid_total` is still pending. The runner has exited. Inspect the retained
results:

```sh
flow inspect --db orders.sqlite
```

The report shows `read_orders` as `succeeded` with the metadata of its stored
rows under `outputs` (codec, digest and size, not the rows themselves) and
`paid_total` as `ready`, still to run. Move the CSV aside and resume with the same
workflow file, database, and artifact directory:

```sh
mv orders.csv orders.csv.saved
flow resume orders.py --db orders.sqlite --artifact-root "$PWD/artifacts"
```

The resume command exits `0`. `paid_total` is now `succeeded` with
`"value": 4000`. `read_orders` wasn't run again: the file it needs is absent,
and its accepted rows are still available from the run's stored values.

## Inspect without the workflow source

```sh
mv orders.py orders.py.saved
flow inspect --db orders.sqlite
```

You can still see which tasks succeeded and the total. Inspection reads the
database without starting workers, importing the workflow, or decoding the
saved rows. Keep the database and artifact directory together if you want to
resume work; keep the original workflow source for exact resume.

## Where to go next

- [Fetch real data from the World Bank API and write a CSV](world-bank-etl.md).
- [Resume after runner exit](../runbooks/resume.md), including the
  distinction between pending work and an uncertain attempt.
- [Pass other Python objects between tasks](../runbooks/local-python-tasks.md#pass-a-python-object-between-tasks).
- [Declare the workflow in YAML](../runbooks/yaml-dag.md).
- [Run workers on a shared PostgreSQL deployment](../runbooks/shared-deployments.md).
- Look up a function in the [Python SDK reference](../reference/python-sdk.md)
  or a command in the [command-line reference](../reference/cli/index.md).
