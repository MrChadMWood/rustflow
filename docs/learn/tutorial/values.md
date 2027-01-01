# 3. Pass values between tasks

In this step the tasks stop passing lists of strings and pass your own Python
objects: a dataclass with a date in it. You write no code to save or load
them.

## Before you start

You need the files from [step 2](stop-and-continue.md).

## Write it

Replace `orders.py` with this version. The highlighted lines are new:

```python title="orders.py" hl_lines="1-2 8-13 19-23 28 31-34 37-38 41"
--8<-- "examples/tutorial/03-values/orders.py"
```

`read_orders` now returns a list of `Order` objects. Two tasks take that
list: `paid_total` and the new `busiest_day`, which returns a
`datetime.date`. `report` takes both results.

```mermaid
flowchart LR
    read_orders --> paid_total --> report
    read_orders --> busiest_day --> report
```

## Run it

Give this run a name with `--run-id`, so that you can ask for it later:

```sh
rflow run orders.py --db run.sqlite --run-id objects
cat report.txt
```

```text title="Output"
…
Paid orders: 101.00
Busiest day: Tuesday 01 December 2026
```

The first line of output is the run's JSON, as before. The report shows that
`report` received a real `date`: it formatted the weekday from it.

## What happened

When a task returns, RustFlow encodes the value and stores it with the run.
Each task that takes it as an input gets a decoded copy of the same type: a
list of `Order` objects, with `date` and `bool` fields, not strings.

This works for numbers, strings, bytes, lists, tuples, dictionaries, sets,
dates and times, `Decimal`, `UUID`, enums and dataclasses of those, and for
NumPy arrays and pandas, polars and PyArrow tables when those packages are
installed. [Pass values and choose a codec](../../guides/author/values.md)
lists every type and shows how to use pickle or your own codec for
anything else.

Because you edited `orders.py`, this was a new run of a new plan. The
database now holds three runs, listed here newest first:

```sh
rflow runs list --db run.sqlite --newest
```

```json title="Output"
{
  "runs": [
    {"run": "objects", "state": "succeeded", "task_count": 4},
    {"run": "…", "state": "succeeded", "task_count": 3},
    {"run": "…", "state": "succeeded", "task_count": 3}
  ]
}
```

With more than one run in the database, `rflow inspect` needs to know which
one you mean:

```sh
rflow inspect --db run.sqlite --run-id objects
```

```json title="Output"
{
  "tasks": {
    "paid_total": {"state": "succeeded", "value": 10100},
    "busiest_day": {
      "state": "succeeded",
      "outputs": {"return": {"representation": "inline", "size": 29, "digest": "sha256:…"}}
    }
  }
}
```

The report prints a stored value under `value` when it is plain JSON, such
as the number `10100`. For any other type, such as the date, it shows how
the value is stored instead: `inline` in the database, its size in bytes and
its digest.

!!! tip

    A value up to 16 KiB is stored in the database. To pass larger values,
    give the run a directory to keep them in:
    `rflow run orders.py --db run.sqlite --artifact-root artifacts`. See
    [Pass values and choose a codec](../../guides/author/values.md).

## Recap

- A task returns a plain Python value. RustFlow stores it and gives
  each consumer a copy of the same type.
- Several tasks can take the same result, and a task can take several.
- An edited flow is a new plan, and `rflow run` starts a new run of it.

## Next

Every run so far succeeded. In [4. When a task fails](failure.md) one does
not.
