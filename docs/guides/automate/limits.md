# Limit how many tasks run at once

A *named limit* bounds how many of its member tasks run at the same time on
a target, whichever flow, run or worker they belong to. Use one for a
resource that several tasks share and that takes only so much at once: a
database, a vendor API, a file that two flows write.

## Example

Two flows load the same warehouse, which takes one load at a time:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/limits/rflow_project.yml"
```

`orders.load` waits for a file named `done`, so that it is still running
while you look:

```python title="flows/orders.py"
--8<-- "examples/guides/limits/flows/orders.py"
```

```python title="flows/invoices.py"
--8<-- "examples/guides/limits/flows/invoices.py"
```

Apply the project, start a run of `orders` in the background, and once its
load runs, start `invoices` and work the target:

```sh
rflow run --target local --apply > /dev/null 2>&1
rflow run --target local orders > orders.log 2>&1 &
until [ -e orders-loading ]; do sleep 0.2; done
rflow deploy submit --flow invoices --run-id invoices-1 --target local > /dev/null
rflow run --target local | tail -n 1
```

```json title="Output"
{"event": "exited", "exit": "idle", "claimed": 0,
 "pending": {"named_limit": 1, "running": 1}}
```

The second command started nothing: `invoices.load` is `ready` and waits
for the limit's one slot. Other tasks of the same run are not held back.

## See who holds a slot and who waits

```sh
rflow limits show warehouse --target local
```

```json title="Output"
{"limit": {"name": "warehouse", "slots": 1, "running": 1, "free": 0, "waiting": 1},
 "holders": [{"task": "load", "state": "reserved", "epoch": 1}],
 "holds": [],
 "waiters": [{"run": "invoices-1", "task": "load", "state": "ready"}]}
```

`holders` are the running members, oldest first, and `waiters` are in the
order they will be offered a slot. The waiting task says so itself:

```sh
rflow explain --run-id invoices-1 --task load --target local
```

```json title="Output"
{"waiting_on": {"limit": "warehouse", "reason": "slots", "slots": 1,
                "holders": [{"task": "load", "state": "reserved"}]}}
```

When the slot is freed, the task that has waited longest starts. Let the
orders load finish and work the target again:

```sh
touch done
until grep -q '"event":"exited"' orders.log; do sleep 0.2; done
rflow run --target local > /dev/null
rflow runs list --target local --flow invoices
```

```json title="Output"
{"runs": [{"run": "invoices-1", "flow": "invoices", "state": "succeeded"}]}
```

## Name the members

Members are tasks named `FLOW.TASK`, the tasks of a `workers.groups` group,
or the tasks that declare a group in code (`@task(groups=["loaders"])`):

```yaml
workers:
  groups:
    loaders: {tasks: [orders.load, invoices.load]}
limits:
  warehouse: {slots: 4, groups: [loaders]}
```

A member takes one slot of every limit it belongs to when a worker starts
it, and gives it back when the attempt ends.

## Pause a limit

Stop new starts while the resource is down, without editing the project:

```sh
rflow limits pause warehouse --reason "warehouse maintenance" --target local
```

```json title="Output"
{"limit": {"name": "warehouse", "paused": true, "paused_until_ms": null,
           "pause": {"reason": "warehouse maintenance"}}}
```

Running members finish; no member starts until `rflow limits resume
warehouse --target local`, or until the end of `--for 30m`. The pause is
stored on the target: it survives worker restarts and applies, and no plan
shows it. While the only work left waits for a pause with no end,
`rflow run --target T FLOW` exits 4 (`RUN_BLOCKED`) and names the resume
command.

```sh
rflow limits resume warehouse --target local
```

```json title="Output"
{"limit": {"name": "warehouse", "paused": false}}
```

## Change or remove a limit

Edit `slots` or the members, plan and apply. Only the limit changes: no flow
is updated and no run is resubmitted. Raising `slots` starts waiting tasks at
once; lowering it stops nothing, and no member starts until fewer are in
use. Removing the limit from the file retires it at the next apply, and its
waiting tasks start.

## What can go wrong

| What you see | Cause | Do |
| --- | --- | --- |
| a task stays `ready`, `pending.named_limit` counts it | every slot is taken | `rflow limits show NAME` names the holders. |
| a slot listed under `holds` | its task's worker was lost and the task is [held](../run/held-task.md): the lost attempt may still use the resource | Resolve the hold with the `recover` command shown; any decision but `abandon` frees the slot. |
| `RUN_BLOCKED`, exit 4 | the run waits for a limit paused without an end | `rflow limits resume NAME`. |

A task declared `loss_policy="retry_safe"` never keeps a slot after a lost
worker.

## Related

- [Project file: Named limits](../../reference/project-file.md#named-limits)
  lists every field.
- [Pace calls to a rate-limited service](pacing.md) adds a rate to a limit.
- [Resolve a held task](../run/held-task.md) frees a slot a held task keeps.
