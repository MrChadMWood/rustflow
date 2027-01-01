# Start a flow when something happens

A *trigger* starts runs of one flow when a condition over what the target
has recorded becomes true: another flow's run finished, an asset changed,
or a consumer has a backlog. Use one instead of a schedule when a flow
should follow the work it depends on, not the clock.

## Example

This project has two flows, `orders` and `report`, and one trigger: after
each successful run of `orders`, start `report`.

```yaml title="rflow_project.yml"
--8<-- "examples/guides/triggers/rflow_project.yml"
```

```python title="flows/orders.py"
--8<-- "examples/guides/triggers/flows/orders.py"
```

```python title="flows/report.py"
--8<-- "examples/guides/triggers/flows/report.py"
```

Apply the project and run `orders`. The same command evaluates the
trigger once more before it exits, so it also starts and runs `report`:

```sh
rflow run --target local orders --apply 2> /dev/null
```

```json title="Output"
{"action": "started", "state": "active", "task_count": 2}
{"event": "registered", "namespace": "shop"}
{"event": "exited", "exit": "idle", "automation": {"requested": 1, "dispatched": 1},
 "runs": {"succeeded": 2, "failed": 0}}
```

The trigger's run is named `after-orders:` followed by the run of `orders`
it answers:

```sh
rflow runs list --target local --flow report
```

```json title="Output"
{"runs": [{"run": "after-orders:run-…", "flow": "report", "state": "succeeded",
           "context": {"kind": "condition", "automation": "after-orders",
                       "upstream": {"flow": "orders", "outcome": "succeeded"}}}]}
```

A failed run of `orders` starts nothing, and no upstream run ever starts
two runs of `report`, even when a worker dies. A task reads why its run
exists with `rflow.local.run_context()`.

## See what a trigger decided

```sh
rflow triggers list --target local
```

```json title="Output"
{"triggers": [{"name": "after-orders", "flow": "report", "kind": "condition",
               "state": "active", "managed_by": "project:shop"}]}
```

`rflow triggers show --target local after-orders` adds the requests it made
and each stored evaluation, with the value of every part of the condition,
`true`, `false` or `unknown`, and the reason, such as `no_finished_run`.
Workers evaluate a trigger every 30 seconds by default; `every:` changes
that.

## Pause and catch up

While a trigger is paused it starts nothing. On resume, `--catch-up`
decides what happens to the upstream runs that finished meanwhile: `latest`
(the default) starts one run for the newest, `all` one for each, `none`
none.

```sh
rflow triggers pause --target local after-orders > /dev/null
rflow run --target local orders > /dev/null
rflow run --target local orders > /dev/null
rflow triggers resume --target local after-orders > /dev/null
rflow run --target local | tail -n 1
```

```json title="Output"
{"event": "exited", "automation": {"requested": 1, "dispatched": 1},
 "runs": {"succeeded": 1}}
```

Two runs of `orders` finished while the trigger was paused, and one run of
`report` followed. If the project file sets `paused: true` or `false`, the
project owns that state and the next plan shows an operator's change as
drift.

## Trigger on assets

A condition can read assets instead of runs, and combine parts with `all`,
`any` and `not`:

```yaml
triggers:
  refresh-report:
    flow: report
    when:
      all:
        - {asset: "sales:orders", is: updated}
        - not: {asset: "sales:fx", is: missing}
    every: 1m
```

`updated` is true while the asset has a materialization newer than the one
the trigger last acted on; a write by the trigger's own run never counts.
`materialized`, `checked`, `stale` and `in-progress` are states, not changes.
For a partitioned asset the condition is evaluated per partition, and each
true partition starts one run that selects it.

## Trigger on a backlog

`{consumer: NAME, is: pending}` is true while a
[consumer](../data/consumers.md) has landed versions it has not yet
consumed, so a load starts whenever a backlog builds up:

```yaml
triggers:
  backlog:
    flow: load
    when: {consumer: load.apply.batches, is: pending}
```

## What can go wrong

| Message or state | Cause | Do |
| --- | --- | --- |
| `CONDITION_INVALID` | a malformed condition, or one on the trigger's own flow | Fix the file and line the plan names. |
| a part is `unknown` | the engine cannot judge it, for example a flow that is not applied | `rflow triggers show` gives the reason; `unknown` never starts a run. |
| nothing starts | no worker holds the `automation` role, or the trigger is paused | Run `rflow run --target T` or a worker; check `state`. |
| a run waits | `max-backlog` (16) requests are already outstanding | Let them finish, or raise `max-backlog`. |

Removing a trigger from the project retires it at the next apply.

## Related

- [Project file: Triggers](../../reference/project-file.md#triggers) lists
  every field and condition.
- [Run flows on a schedule](schedules.md) starts runs by the clock.
- [Start runs from a sensor](sensors.md) looks for new work with your own
  code.
