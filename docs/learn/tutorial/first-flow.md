# Run and continue your first workflow

Read a small orders export and total the paid orders with one Python file.
Then stop a run after RustFlow saves the rows, and finish the report by
repeating the same command after the CSV is gone. This tutorial uses the installed Alpha Preview
and a SQLite file. It needs no server.

## Before you start

[Install](../install.md) RustFlow into a virtual environment and
activate it. Then work in a new directory outside the source checkout, on
persistent local storage. Create a new directory each time you start the
tutorial.

```sh
work=$(mktemp -d "$HOME/rustflow-orders.XXXXXX")
cd "$work"
rflow --version
```

## Write and run the workflow

Save this sample export as `orders.csv`:

```text title="orders.csv"
order_id,status,amount_cents
101,paid,1250
102,pending,900
103,paid,2750
```

Save this workflow as `orders.py`:

```python title="orders.py"
from csv import DictReader

from rflow.local import run, task


@task
def read_orders():
    with open("orders.csv", newline="", encoding="utf-8") as source:
        return list(DictReader(source))


@task(inputs={"orders": "read_orders"})
def paid_total(orders):
    return sum(int(o["amount_cents"]) for o in orders if o["status"] == "paid")


if __name__ == "__main__":
    print(run(__file__, db="orders.sqlite")["tasks"]["paid_total"]["value"])
```

Both files are in the repository under `examples/tutorials/first-workflow/`.

`inputs` binds the return value from `read_orders` to the `orders` parameter.
It also establishes execution order. Neither function opens a file to save a
value or serializes one: RustFlow stores the returned list with the run in
the database and passes it to `paid_total`.

Run the file with Python:

```sh
python orders.py
```

It prints `4000`. `run(__file__, ...)` plans the file without running it, then
runs each task in a worker. The workers import `orders.py` as the module
`orders`, so the `if __name__ == "__main__":` block runs only in your
process. The run and both results are now in `orders.sqlite`.

## Stop after the extract, then finish the report

The `rflow` command runs the same file from the shell. Start a run in a new
database and let the runner perform one attempt:

```sh
rflow run orders.py --db stopped.sqlite --max-attempts 1
```

This command deliberately exits with status `1`: `read_orders` succeeded,
and `paid_total` is still pending. The runner has exited. Inspect the retained
results:

```sh
rflow inspect --db stopped.sqlite
```

The report shows `read_orders` as `succeeded`, with the saved rows under
`value` and how they are stored under `outputs` (digest and size), and
`paid_total` as `ready`, still to run. Move the CSV aside and run the same
command again, without `--max-attempts`:

```sh
mv orders.csv orders.csv.saved
rflow run orders.py --db stopped.sqlite
```

The command exits `0` and notes on standard error that it continued the
unfinished run. `paid_total` is now `succeeded` with `"value": 4000`.
`read_orders` wasn't run again: the file it needs is absent, and its accepted
rows are still available from the run's stored values.

`rflow run` continues the one unfinished run of the workflow when there is
one, and starts a new run only when there is none, so a scheduled job can
repeat the same command; see
[Run from a scheduler](../../guides/author/tasks.md#run-from-a-scheduler).
`rflow resume` does the same but never starts a run, and `rflow run --new-run`
always starts one.

## Inspect without the workflow source

```sh
mv orders.py orders.py.saved
rflow inspect --db stopped.sqlite
```

You can still see which tasks succeeded and the total. Inspection reads the
database without starting workers or importing the workflow. Keep the
database if you want to continue work, and keep the original workflow source:
a changed workflow is a new plan revision, and it starts a new run.

## Where to go next

- [Fetch real data from the World Bank API and write a CSV](../examples/world-bank-etl.md).
- [Resume after runner exit](../../guides/run/resume.md), including the
  distinction between pending work and an uncertain attempt.
- [Pass other Python objects between tasks](../../guides/author/tasks.md#pass-a-python-object-between-tasks).
- [Declare the workflow in YAML](../../guides/author/yaml.md).
- [Run workers on a shared PostgreSQL deployment](../../guides/deploy/shared-deployment.md).
- Look up a function in the [Python SDK reference](../../reference/python-sdk.md)
  or a command in the [command-line reference](../../reference/cli/index.md).
