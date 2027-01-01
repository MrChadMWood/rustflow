# 7. Make it a project

In this step you move the flow into a *project*: a directory with a
`rflow_project.yml` file, your flows, and named *targets* to run them on.
Schedules, backfills and shared workers all need a project.

## Before you start

You need the files from [step 6](assets.md).

## Write it

Move the flow into a `flows` directory:

```sh
mkdir flows
mv orders.py flows/orders.py
```

Save this as `rflow_project.yml`, next to `orders.csv`:

```yaml title="rflow_project.yml"
--8<-- "examples/tutorial/07-project/rflow_project.yml"
```

The project is called `shop`. It has one target, `local`, which keeps its
state in a SQLite file. Every Python file in `flows/` is a flow, named by
its file:

```sh
rflow project flows
```

```text title="Output"
orders	python	flows/orders.py	3 tasks
```

## Run it

```sh
rflow run --target local orders --apply
```

```json title="Output"
{"action": "started", "state": "active", "task_count": 3}
{"event": "registered", "namespace": "shop"}
{"event": "exited", "exit": "idle", "claimed": 3, "succeeded": 3,
 "runs": {"succeeded": 1, "failed": 0}}
```

This one command did three things:

1. `--apply` created the target's database and *applied* the project to it:
   it registered the flow `orders` and the project's settings.
2. It started a run of `orders`. That is the first line of output.
3. It worked as a *worker* until nothing was left to do, and exited. Those
   are the second and third lines.

The run is in the target now. Tasks run from the project directory, so the
report is where it was:

```sh
rflow runs list --target local
cat out/report.txt
```

```text title="Output"
…
Paid orders: 101.00
```

## What happened

A target remembers which version of the project it runs. Without `--apply`,
`rflow run --target` refuses a project that changed since it was applied,
so that an edit never reaches a target by accident. Try it: add a comment
line to the flow, then run it without `--apply`.

```sh
echo "# reviewed" >> flows/orders.py
rflow run --target local orders
```

```text title="Standard error, exit status 2"
rflow: PROJECT_NOT_APPLIED: target local applied project generation 1, and the project changed since (update flow orders); apply it first (`rflow project plan --target local --out plan.json`, then `rflow project apply plan.json`), or apply it as part of this run with `rflow run --target local orders --apply`; nothing was written
```

The message names the two ways forward. The careful one is *plan, then
apply*: the plan lists every change, and you apply exactly that plan.

```sh
rflow project plan --target local --out plan.json
```

```text title="Output"
update flow orders
  revision: … -> …  (derived, flows/orders.py)
1 changes; plan written to plan.json
```

```sh
rflow project apply plan.json
```

```text title="Output"
applied generation 2 (1 changes)
```

## Recap

- A project is a directory with `rflow_project.yml` and a `flows`
  directory. A target is a place to run it.
- `rflow run --target T FLOW` starts a run and works until it is done.
- A target runs only what was applied to it. `rflow project plan` shows
  the changes and `rflow project apply` makes them.

## Next

The command still has to be typed. In
[8. Run it on a schedule](schedule.md) the project starts its own runs.
