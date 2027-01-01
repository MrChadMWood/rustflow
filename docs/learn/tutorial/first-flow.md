# 1. Your first flow

In this step you write three Python functions, mark them as tasks and run
them in order. RustFlow saves every result in a SQLite file as it goes.

## Before you start

You need the `rflow` command and an empty directory; see
[Before you start](index.md#before-you-start).

## Write it

Save this orders export as `orders.csv`:

```text title="orders.csv"
--8<-- "examples/tutorial/01-first-flow/orders.csv"
```

Save this flow as `orders.py`:

```python title="orders.py"
--8<-- "examples/tutorial/01-first-flow/orders.py"
```

`@task` marks a function as a task. `inputs` says where a parameter comes
from: `paid_total` receives what `read_orders` returned, and `report`
receives what `paid_total` returned. That also fixes the order: a task runs
after the tasks it takes inputs from.

## Run it

```sh
rflow run orders.py --db run.sqlite
```

```json title="Output"
{
  "run": "…",
  "state": "succeeded",
  "counts": {"succeeded": 3},
  "tasks": {
    "read_orders": {"state": "succeeded", "attempts": 1},
    "paid_total": {"state": "succeeded", "attempts": 1, "value": 10100},
    "report": {"state": "succeeded", "attempts": 1, "value": "report.txt"}
  }
}
```

The command exits with status `0` because every task succeeded. The last task
wrote the report:

```sh
cat report.txt
```

```text title="Output"
Paid orders: 101.00
```

## What happened

`rflow run` read `orders.py` without running it to find the tasks and their
inputs. That is the *plan*. It then created a *run* of the plan in
`run.sqlite` and started each task in a separate Python process, in order.
When a task returned, RustFlow stored its return value with the run and
passed it to the next task. No task opened a file to hand its result on.

The run is still in the database. Read it again at any time, without
running anything:

```sh
rflow inspect --db run.sqlite
```

```json title="Output"
{
  "state": "succeeded",
  "tasks": {
    "paid_total": {"state": "succeeded", "value": 10100}
  }
}
```

## Recap

- A flow is a Python file. A task is a function marked with `@task`.
- `inputs={"parameter": "task"}` passes a result and sets the order.
- `rflow run FILE --db DATABASE` runs the flow and stores each result.
- `rflow inspect --db DATABASE` reads the stored run.

## Next

The run finished in one go. In
[2. Stop and continue](stop-and-continue.md) you stop one partway and finish
it later.
