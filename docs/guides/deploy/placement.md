# Choose which worker runs a task
<!-- generated: status placement -->
<!-- end generated: status placement -->

A task can require a capability, such as a GPU, and a group of tasks can be
routed to a pool of workers. Use this when only some hosts can run some
tasks: the one with the GPU, the one that reaches a warehouse, the one with
a licence.

## Example

Start from a project applied to a target. `score` requires the capability
`gpu`, declared on the task:

```python title="flows/orders.py" hl_lines="9"
--8<-- "examples/guides/placement/flows/orders.py"
```

The project puts `report` in the group `reports` and routes that group to
the pool `reporting`:

```yaml title="rflow_project.yml" hl_lines="7-12"
--8<-- "examples/guides/placement/rflow_project.yml"
```

```sh
rflow deploy init --target prod > /dev/null
rflow project plan --target prod --out plan.json > /dev/null
rflow project apply plan.json > /dev/null
rflow deploy submit --flow orders --run-id orders-1 --target prod > /dev/null
```

A worker with no capability and no pool runs `extract` and nothing else:

```sh
rflow worker --target prod --logical-id cpu-1 --idle-exit 1 | tail -n 1
```

```json title="Output"
{"event": "exited", "exit": "idle", "claimed": 1, "succeeded": 1,
 "pending": {"ready": 1, "waiting": 1}}
```

## Ask why a task waits

`rflow tasks explain` judges every live worker against a task, with the
same checks as a claim. Start `cpu-1` again and ask about `score`:

```sh
rflow worker --target prod --logical-id cpu-1 > cpu-1.log 2>&1 &
until grep -q registered cpu-1.log; do sleep 0.2; done
rflow tasks explain --run-id orders-1 --task score --target prod
kill $!
```

```json title="Output"
{
  "task": "score",
  "declared": {"requires": ["gpu"]},
  "eligible_workers": 0,
  "admitting_workers": 0,
  "workers": [
    {"logical_id": "cpu-1", "eligible": false,
     "reasons": [{"code": "missing_capability", "detail": "gpu"}]}
  ]
}
```

`admitting_workers: 0` means no live worker may take the task now. The
reason codes are in the table below.

## Start the workers that can

A worker declares capabilities with `--capability` and joins pools with
`--pool`. `gpu-1` may run only `score`:

```sh
rflow worker --target prod --logical-id gpu-1 --capability gpu --allow-task score --idle-exit 1 | tail -n 1
rflow worker --target prod --logical-id report-1 --pool reporting --idle-exit 1 | tail -n 1
rflow deploy inspect --run-id orders-1 --target prod
```

```json title="Output"
{"event": "exited", "exit": "idle", "claimed": 1, "succeeded": 1}
{"event": "exited", "exit": "idle", "claimed": 1, "succeeded": 1}
{
  "run": "orders-1",
  "state": "succeeded",
  "tasks": {
    "extract": {"state": "succeeded"},
    "score": {"state": "succeeded"},
    "report": {"state": "succeeded", "value": 40.0}
  }
}
```

## What makes a worker eligible

A worker claims a task only when all of these hold. A refusal writes
nothing: the task stays `ready` for a worker that may take it.

| Rule | Set with | Reason code when it fails |
| --- | --- | --- |
| it has every required capability | `@task(requires=[...])`; the worker's `--capability`, and the measured `os:linux`, `arch:x86_64`, `python:3.14` | `missing_capability` |
| its allow list selects the task | `--allow-task`, `--allow-group` | `outside_allow_list` |
| its exclude list does not | `--exclude-task`, `--exclude-group` | `explicitly_excluded` |
| the task's route names its pool or its name | `workers.routes.groups.NAME` in the project | `pool_not_routed`, `worker_not_routed` |
| it serves the task's queue | `--queue` | `queue_not_served` |
| it holds the `tasks` role | `--role` | `role_not_held` |

A group lists tasks as `FLOW.TASK` under `workers.groups`; a task may also
name groups in code with `@task(groups=[...])`.

??? note "Details"

    - Applying the project publishes the routes as the deployment's
      policy. `rflow policy show --target T` prints it with its generation.
      Without a project, `rflow policy publish FILE --expect-generation N`
      publishes a JSON policy document; once a project manages the policy,
      that is refused with `RESOURCE_MANAGED_BY_PROJECT`.
    - Every claim sees one policy generation, wholly before or after a
      change, and each attempt records the capability revision and the
      policy generation that admitted it.
    - An **owned domain** is a set of tasks only one worker incarnation may
      run: `rflow domains assign NAME --owner INCARNATION`,
      `rflow domains release NAME`, `rflow domains list`. Until a domain is
      assigned, its tasks wait. Assign it again to the replacement when you
      replace the owner.
    - `rflow workers inspect INCARNATION --run-id RUN` shows which of a
      run's tasks one worker can claim.
    - Placement routes work; it is not isolation. A process with the
      deployment's credentials can declare any capability.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| a task stays `ready`, `admitting_workers: 0` | no live worker is eligible | `rflow tasks explain`; start a worker with the missing capability or pool |
| `names no group in workers.groups` | a route names an undeclared group | declare the group under `workers.groups` |
| `DOMAIN_WITHOUT_COMMON_PROFILE` | the domain's owner cannot run all of its tasks | assign a worker eligible for every task of the domain |

## Related

- [`rflow explain`](../../reference/cli/explain.md) and the
  [project file](../../reference/project-file.md)
- [Run workers](workers.md)
- [How a run executes](../../concepts/execution.md)
