# 2. Stop and continue

In this step you stop a run after its first task and finish it later.
RustFlow runs only what is left: the finished task is not run again.

## Before you start

You need `orders.csv`, `orders.py` and `run.sqlite` from
[step 1](first-flow.md).

## Stop a run partway

Start a new run, and let the runner make one attempt before it exits:

```sh
rflow run orders.py --db run.sqlite --new-run --max-attempts 1
```

```json title="Output, exit status 1"
{
  "state": "active",
  "counts": {"succeeded": 1, "ready": 1, "waiting": 1},
  "tasks": {
    "read_orders": {"state": "succeeded", "attempts": 1},
    "paid_total": {"state": "ready", "attempts": 0},
    "report": {"state": "waiting", "attempts": 0}
  }
}
```

`--new-run` starts a run even though the flow has not changed, and
`--max-attempts 1` stands in for anything that stops a runner early: a
closed laptop, a deploy, Ctrl+C. The command exits `1` because the run is
not finished. `read_orders` succeeded and its rows are stored. `paid_total`
is `ready` to run, and `report` is `waiting` for it.

## Continue it

To prove that `read_orders` does not run again, move its input away. Then
repeat the plain `rflow run` command:

```sh
mv orders.csv orders.csv.saved
rflow run orders.py --db run.sqlite
```

```json title="Output"
{
  "state": "succeeded",
  "counts": {"succeeded": 3},
  "tasks": {
    "read_orders": {"state": "succeeded", "attempts": 1},
    "paid_total": {"state": "succeeded", "attempts": 1, "value": 10100},
    "report": {"state": "succeeded", "attempts": 1}
  }
}
```

```text title="Standard error"
rflow: continued unfinished run … (now succeeded)
```

The run finished, and `read_orders` still shows one attempt. It could not
have run a second time: `orders.csv` was gone. `paid_total` received the
rows that were stored the first time.

Put the file back for the next step:

```sh
mv orders.csv.saved orders.csv
```

## What happened

A run is finished when every task has an outcome. Until then,
`rflow run FILE --db DATABASE` continues the unfinished run of that flow, and
it starts a new run only when there is none. So the same command is safe to
repeat, by hand or from cron: it never repeats a task that already
succeeded, and it never starts a second run beside an unfinished one.

!!! note

    `rflow resume orders.py --db run.sqlite` also continues an unfinished
    run, and never starts one. `rflow run --new-run` always starts one.

A flow that you edit is a different plan, so the next `rflow run` starts a
new run of it. You will see this in the next step.

## Recap

- Results are stored as each task finishes, not at the end of the run.
- Repeat `rflow run` to finish a stopped run. Finished tasks are not run
  again.
- The exit status is `0` when the run succeeded and `1` when it failed or
  is not finished.

## Next

So far the tasks passed a list and a number. In
[3. Pass values between tasks](values.md) they pass your own Python objects.
