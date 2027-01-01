# 6. Describe your data

In this step you give the total a name, a description and a check. A named
piece of data is an *asset*. Once RustFlow knows what a task produces, it
can record each version, check it and show where it came from.

## Before you start

You need the files from [step 5](held.md).

## Write it

Replace `orders.py`. The slow `send_report` stand-in is gone, and the total
becomes the asset `orders:paid_total`:

```python title="orders.py" hl_lines="5 7-11 32-36 38-39 42-43"
--8<-- "examples/tutorial/06-assets/orders.py"
```

Three things changed:

1. `asset(...)` declares the asset, with a description and an owner.
2. `paid_total` says that it produces the asset (`assets=`) and that it
   checks it (`checks=`). It returns an `AssetResult` with the value and the
   check's verdict.
3. `report` asks for the asset's data with `total_asset.data()` instead of
   naming the task that makes it.

## Run it

```sh
rflow run orders.py --db run.sqlite
```

```json title="Output"
{
  "state": "succeeded",
  "assets": {"orders:paid_total": {}},
  "tasks": {
    "paid_total": {
      "state": "succeeded",
      "materializations": {
        "orders:paid_total": {
          "coverage": "value",
          "checks": {"not_negative": {"verdict": "pass", "severity": "error"}}
        }
      }
    },
    "report": {"state": "succeeded", "value": "out/report.txt"}
  }
}
```

`paid_total` now has a *materialization*: the record that this run produced
a version of `orders:paid_total`, with the verdict of its check.

## What happened

`report` has no `inputs`. It runs after `paid_total` because it reads the
asset that `paid_total` produces. RustFlow worked the order out from the
data:

```sh
rflow list orders.py
```

```text title="Output"
DAG: 3 tasks
  paid_total: orders <- read_orders.result
  read_orders
  report
```

A check records a verdict; it does not fail the task. If `not_negative`
had returned `False`, `paid_total` would still have succeeded, and its
version of `orders:paid_total` would be recorded with the failed verdict.
`report` reads the asset without a gate, so it would have run on that
version too. A task that must not run on bad data declares a gate on the
asset, as [Check an asset](../../guides/data/checks.md#guard-later-tasks-with-a-gate)
shows: a check of the default severity `error` then stops it.

Assets are also what the later steps build on: a schedule can fill one
asset partition per day ([step 9](backfill.md)), and the catalog shows each
asset with its versions, checks and owners ([step 11](observe.md)).

## Recap

- `asset("key", ...)` names a piece of data. A task lists the assets it
  produces in `assets=`.
- A consumer takes `ASSET.data()` as a parameter default and runs after the
  producer.
- A check's verdict is stored with the version it checked.

## Next

Everything is still one file and one database on the command line. In
[7. Make it a project](project.md) you give the flow a home.
