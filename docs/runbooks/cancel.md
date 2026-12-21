# Cancel work

`flow cancel` stops RustFlow from starting a task, or every task in a run, and
from accepting a late result. It does not kill code that is already running,
so check what a cancelled task may already have done.

## Cancel one task

Use the database of the run and the exact task name that `flow inspect` shows.
Neither command needs the source file or a running runner:

```sh
flow inspect --db run.sqlite
flow cancel transform --db run.sqlite
flow inspect --db run.sqlite
```

On PostgreSQL, use `--postgres` in place of `--db run.sqlite`. From Python,
call `flow_sdk.local.cancel("transform", db="run.sqlite")`. An unknown task or
a missing run is refused; the command never creates a database.

## Read the answer

The command prints what the database decided:

```json
{"version":1,"task":"transform","disposition":"held"}
```

| Disposition | What happened |
| --- | --- |
| `cancelled_before_dispatch` | The task had not started and never will. `inspect` reports `cancelled`. |
| `held` | The task had already started. `inspect` reports `held`. A late result is not accepted, and `resume` does not start it again. See [Resolve a held task](held-task.md). |
| `already_accepted` | The task had already finished. Its result is unchanged. |

Tasks that need the cancelled or held task to succeed are reported as
`blocked`. Other tasks can still finish.

If the command fails, or you do not see its answer, inspect the database
before doing anything else. A missing answer does not mean the cancellation
was not saved.

## Cancel the whole run

```sh
flow cancel --run --db run.sqlite
```

From Python, call `flow_sdk.local.cancel_run(db="run.sqlite")`. Every task
that has not started is cancelled, every finished task keeps its result, and
every running task is held. After that, no task in the run can start. The
answer lists each task's outcome:

```json
{"version":1,"scope":"run","outcome":"partially_completed","tasks":{"extract":"already_accepted","load":"cancelled_before_dispatch","transform":"cancelled_before_dispatch"}}
```

| Outcome | Meaning |
| --- | --- |
| `cancelled` | No task had started. |
| `partially_completed` | Some tasks had already finished; every other task never started. |
| `already_completed` | Every task had already finished. |
| `unresolved` | At least one task was running and is now held. Its code may still be running or may already have had effects. |

`flow inspect` shows the same `cancellation` object beside the task report.
Repeating the command returns the same answer and changes nothing.
