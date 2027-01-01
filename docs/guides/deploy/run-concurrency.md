# Limit concurrent runs of a flow
<!-- generated: status scheduled-command -->
<!-- end generated: status scheduled-command -->

`max-active-runs` caps how many runs of one flow are active at once, on
every host of a deployment. Set it when two runs of a flow must not
overlap, for example two loads into the same table.

## Example

Start from a project applied to a target. Give the flow a limit of one
run, and skip a new run while one is active:

```python title="flows/orders.py"
--8<-- "examples/guides/run-concurrency/flows/orders.py"
```

```yaml title="rflow_project.yml" hl_lines="7-11"
--8<-- "examples/guides/run-concurrency/rflow_project.yml"
```

The limit is deployment state, so apply the project:

```sh
rflow deploy init --target prod > /dev/null
rflow project plan --target prod --out plan.json > /dev/null
rflow project apply plan.json
```

```text title="Output"
applied generation 1 (18 changes)
```

Submit one run and leave it waiting for a worker. It is active until its
tasks have finished:

```sh
rflow deploy submit --flow orders --run-id orders-1 --target prod > /dev/null
```

Now the scheduled command for `orders` starts nothing:

```sh
rflow run --target prod orders
```

```json title="Output, exit status 3"
{"action": "skipped", "code": "RUN_LIMIT_REACHED", "flow": "orders", "message": "…"}
```

```text title="Standard error, exit status 3"
rflow: RUN_LIMIT_REACHED: flow orders has 1 active run (max-active-runs 1, on-limit skip); no run was started
```

Exit `3` tells your scheduler that the run was skipped, not that it failed
(exit `1`) or was refused (exit `2`). `rflow deploy submit --flow orders`
is refused the same way, and nothing is written.

## Queue runs instead of skipping them

With `on-limit: wait`, a new run is created but none of its tasks starts
until the runs before it have finished. Runs start in the order they were
created:

```yaml title="rflow_project.yml" hl_lines="11"
--8<-- "examples/guides/run-concurrency/wait.yml"
```

```sh
rflow project plan --target prod --out plan.json > /dev/null
rflow project apply plan.json > /dev/null
rflow deploy submit --flow orders --run-id orders-2 --target prod
```

```json title="Output"
{
  "run": "orders-2",
  "state": "active",
  "run_limit": {"flow": "orders", "max_active_runs": 1, "on_limit": "wait",
                "ahead": 1, "waiting": true}
}
```

The reply's `run_limit` says the run waits, with one run `ahead` of it.
Any worker then runs both, one after the other:

```sh
rflow run --target prod > /dev/null
rflow runs list --target prod
```

```json title="Output"
{
  "runs": [
    {"run": "orders-1", "flow": "orders", "state": "succeeded"},
    {"run": "orders-2", "flow": "orders", "state": "succeeded"}
  ],
  "next": null
}
```

## Which runs count

| Setting | Meaning |
| --- | --- |
| `max-active-runs: N` | at most N runs of the flow are active; unlimited by default |
| `on-limit: wait` | the new run is created and waits its turn; the default once a limit is set |
| `on-limit: skip` | the new run is not created; the command exits `3` with `RUN_LIMIT_REACHED` |

A run is active while any of its tasks is waiting, ready, running,
deferred, waiting to retry or held. A run with a held task therefore keeps
the flow at its limit until you
[resolve the hold](../run/held-task.md). A cancelled run stops counting
once its tasks are settled. Replaying an existing `--run-id` is never
refused.

??? note "Details"

    - The decision is taken in the transaction that admits the run or
      claims its task, the same way on SQLite and PostgreSQL, so it holds
      across hosts.
    - A run that has started is never stopped by a limit lowered later;
      only runs that have not started wait.
    - A worker passes over waiting runs and still takes the started run's
      next tasks, so a backlog of queued runs drains one run after another.
    - A run the scheduled command started with `on-limit: wait` stays
      active when the command exits; whichever worker runs next takes its
      tasks once the run may start.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `RUN_LIMIT_REACHED` (exit 3) | the flow is at its limit and `on-limit` is `skip` | nothing, if skipping is what you want; otherwise `on-limit: wait` |
| `PROJECT_NOT_APPLIED` naming `update flow orders` | the file sets a limit the target has not applied | `rflow project plan` and `rflow project apply` |
| runs stay `active` and never start | an earlier run of the flow is held or waits for a worker | `rflow runs list --target T --state active`; `rflow recovery list --target T` |

## Related

- [The one scheduled command](scheduled-command.md) and its exit statuses
- [Project file](../../reference/project-file.md)
- [How a run executes](../../concepts/execution.md)
