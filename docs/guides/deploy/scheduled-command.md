# The one scheduled command
<!-- generated: status scheduled-command -->
<!-- end generated: status scheduled-command -->

`rflow run --target T` does the due and unfinished work of a target and
exits, with an exit status your scheduler can act on. Put it in whatever
already starts jobs on your machines; RustFlow runs no service of its own.

## Example

Start from a project with one flow, `orders`, and a target `prod`, here a
SQLite file on this host:

```python title="flows/orders.py"
--8<-- "examples/guides/scheduled-command/flows/orders.py"
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/scheduled-command/rflow_project.yml"
```

Create the deployment and apply the project once, from CI or by hand. A
scheduled job never applies a changed file on its own:

```sh
rflow deploy init --target prod > /dev/null
rflow project plan --target prod --out plan.json > /dev/null
rflow project apply plan.json
```

```text title="Output"
applied generation 1 (18 changes)
```

This is the line the scheduler runs:

```sh
rflow run --target prod orders --max-wall 14m
```

```json title="Output"
{"action": "started", "run": "run-…", "state": "active"}
{"event": "registered", "incarnation": "…"}
{"event": "exited", "exit": "idle", "claimed": 2, "succeeded": 2,
 "runs": {"started": "run-…", "succeeded": 1, "failed": 0, "unsuccessful": []}}
```

The command printed three lines: the run it started, the worker it
registered, and the worker's `exited` event, whose `runs` counts how the
runs ended. It exited `0`.

## Put it in your scheduler

Each scheduler needs only that one line, started in the project directory
(or with `--project DIR`). Bound the job below its interval with
`--max-wall`, so two invocations do not pile up:

=== "cron"

    ```text
    */15 * * * *  cd /srv/shop && rflow run --target prod orders --max-wall 14m
    ```

=== "systemd timer"

    ```ini
    ExecStart=/srv/shop/venv/bin/rflow run --project /srv/shop --target prod orders --max-wall 14m
    ```

=== "CI schedule"

    ```yaml
    run: rflow run --project /srv/shop --target prod orders --max-wall 14m
    ```

=== "Batch or serverless job"

    ```yaml
    command: ["rflow", "run", "--project", "/srv/shop", "--target", "prod", "orders", "--max-wall", "14m"]
    ```

The job's compute, its image and its schedule are yours. The image needs
the `rflow` wheel and the packages your tasks import; see
[Choose what to install](../../learn/choose-what-to-install.md).

## Run only what is waiting

Without a flow name the command starts nothing new. It runs the
unfinished work of the target, such as a run submitted earlier or a
schedule's due tick, and exits. With nothing to do it prints one line and
writes nothing:

```sh
rflow run --target prod
```

```json title="Output"
{"event": "exited", "exit": "no_work", "registered": false, "claimed": 0}
```

Use this form on extra nodes, or for a target whose flows run from
`schedules:` in the project file
([Run flows on a schedule](../automate/schedules.md)).

## Read the exit status

The status covers the run the command started and every run whose task
its worker ran:

| Exit | Code on standard error | Meaning |
| --- | --- | --- |
| `0` | | Each run succeeded or is still active, or there was nothing to do |
| `1` | `RUN_FAILED` | A run failed |
| `2` | a refusal, such as `PROJECT_NOT_APPLIED` | Nothing was started |
| `3` | `RUN_LIMIT_REACHED` | The flow is at its run limit and skips ([Limit concurrent runs of a flow](run-concurrency.md)), or a second signal stopped the worker |
| `4` | `RUN_BLOCKED` | A run waits for an operator: a held task anywhere on the target, or a paused limit |
| `5` | `RUN_CANCELLED` | A run was cancelled |

Each run behind `1`, `4` or `5` is named on standard error with its code,
so cron's failure mail or your job monitor reports it. A changed project
file that the target has not applied is refused, and nothing is written.
Here the change is a run limit for `orders`:

```sh
printf 'flows:\n  settings:\n    orders:\n      max-active-runs: 1\n' >> rflow_project.yml
rflow run --target prod orders
```

```text title="Standard error, exit status 2"
rflow: PROJECT_NOT_APPLIED: target prod applied project generation 1, and the project changed since (update flow orders); apply it first (`rflow project plan --target prod --out plan.json`, then `rflow project apply plan.json`), or apply it as part of this run with `rflow run --target prod orders --apply`; nothing was written
```

Apply the change (`rflow project plan` and `rflow project apply`), or add
`--apply` to the scheduled line to apply it as part of the run.

## Bound the work

| Option | Effect |
| --- | --- |
| `--max-wall DURATION` | stop claiming after this long (`90s`, `14m`, `1h`), finish what is held, exit `0` with the run still active |
| `--max-items N` | stop claiming after N claims |
| `--idle-exit SECONDS` | wait up to this long for more work, such as the next tick, before exiting |
| `--role R` | claim only this kind of work, such as `tasks` or `maintenance` |
| `--run-id RUN` | submit this run id instead of a generated one; the same id again replays |

A run the command started is worked until it ends: a retry's backoff or a
deferred task's wake is waited for. Stopped by `--max-wall` or a signal,
the command leaves the run active for the next invocation. A
maintenance-only job on its own schedule is
`rflow run --target prod --role maintenance --max-wall 5m`
([Run maintenance](maintenance.md)).

??? note "Details"

    - Two invocations at the same moment, on one machine or two, start two
      runs with distinct ids, and both finish.
    - The command uses the same worker loop as `rflow worker`; there is no
      second scheduler. Worker options (`--slots`, `--allow-task`, …) pass
      through; see [Run workers](workers.md).
    - The exit is decided from the store, not by a timer: once the tasks
      it claimed have finished, it exits as soon as a last look finds
      nothing it may run. Work that becomes ready after that look is left
      for the next invocation and counted in the `exited` event's
      `pending`.
    - The command keeps the target's connection settings in an
      owner-private temporary directory, `rflow-run-PID-*`, while it runs.
      One killed with `SIGKILL` leaves it behind; the next `--target`
      command of the same user removes it.

## What can go wrong

| Message or code | Cause | What to do |
| --- | --- | --- |
| `PROJECT_NOT_APPLIED` (exit 2) | the project file changed since the target applied it | `rflow project plan` and `rflow project apply`, or `--apply` |
| `DEPLOY_NOT_FOUND` from `rflow project plan` | a SQLite target that does not exist yet | `rflow deploy init --target T`, or `--apply` |
| exit `4` with a run you did not touch | a task is held somewhere on the target | `rflow recovery list --target T`; [Resolve a held task](../run/held-task.md) |

## Related

- [`rflow run`](../../reference/cli/run.md) and
  [Exit statuses](../../reference/exit-status.md)
- [Create a shared deployment](shared-deployment.md): the same line on
  PostgreSQL, on several hosts
- [How a run executes](../../concepts/execution.md)
