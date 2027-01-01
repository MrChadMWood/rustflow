# 4. When a task fails

In this step a task fails. You read why, fix the cause and run only the
failed task again. The tasks that succeeded keep their results.

## Before you start

You need the files from [step 3](values.md).

## Write it

The report should go to its own directory. Change the `report` task at the
end of `orders.py`:

```python title="orders.py" hl_lines="39 42"
--8<-- "examples/tutorial/04-failure/orders.py"
```

## Run it

Run the flow, and name the run `monday`:

```sh
rflow run orders.py --db run.sqlite --run-id monday
```

```json title="Output, exit status 1"
{
  "run": "monday",
  "state": "failed",
  "counts": {"succeeded": 3, "failed": 1},
  "tasks": {
    "read_orders": {"state": "succeeded"},
    "paid_total": {"state": "succeeded", "value": 10100},
    "busiest_day": {"state": "succeeded"},
    "report": {
      "state": "failed",
      "attempts": 1,
      "failure": "task",
      "failure_message": "FileNotFoundError: [Errno 2] No such file or directory: 'out/report.txt'"
    }
  }
}
```

The run failed and the command exits `1`. Three tasks succeeded. `report`
raised an exception, and `failure_message` holds it: the directory `out`
does not exist.

## Fix the cause and rerun the task

The code is right; the directory is missing. Create it, then ask for
`report` to run again. `--dry-run` first shows what would happen and writes
nothing:

```sh
mkdir out
rflow rerun orders.py --parent monday --from report --db run.sqlite --dry-run
```

```json title="Output"
{
  "dry_run": true,
  "decision": {
    "parent": "monday",
    "counts": {"bind": 3, "run": 1, "skip": 0},
    "tasks": [
      {"task": "busiest_day", "action": "bind", "reason": "reused"},
      {"task": "paid_total", "action": "bind", "reason": "reused"},
      {"task": "read_orders", "action": "bind", "reason": "reused"},
      {"task": "report", "action": "run", "reason": "selected"}
    ]
  }
}
```

`run` means the task runs again. `bind` means the new run reuses the result
the task already has. Now do it:

```sh
rflow rerun orders.py --parent monday --from report --db run.sqlite --run-id monday-fixed
cat out/report.txt
```

```text title="Output"
…
Paid orders: 101.00
Busiest day: Tuesday 01 December 2026
```

## What happened

A failed task is an outcome, so the run `monday` is finished, and it stays
in the database exactly as it ended. `rflow rerun` made a second run,
`monday-fixed`, linked to the first. It ran `report` and took the other
three results from `monday` without running their tasks:

```sh
rflow runs list --db run.sqlite --newest --limit 2
```

```json title="Output"
{
  "runs": [
    {"run": "monday-fixed", "state": "succeeded"},
    {"run": "monday", "state": "failed"}
  ]
}
```

!!! note "Failures that go away on their own"

    Some failures need no fix, only a second try: a service that is briefly
    down, a file that has not arrived yet. A task can ask for that with
    `@task(retry={"delay_ms": 5000, "on": ["TimeoutError"]})`. RustFlow then
    waits and runs the task again within the same run. See
    [Retry failed tasks](../../guides/run/retry.md).

## Recap

- A task that raises an exception is `failed`. The tasks that need it do
  not run, and the run exits `1`.
- `rflow inspect` shows the exception in `failure_message`.
- `rflow rerun FILE --parent RUN --from TASK` runs the tasks you name in a
  new run and reuses every other result.

## Next

This failure was clear: RustFlow saw the exception. In
[5. When a runner disappears](held.md) nobody sees how the task ended.
