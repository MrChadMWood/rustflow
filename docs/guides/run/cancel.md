# Cancel work
<!-- generated: status cancel -->
<!-- end generated: status cancel -->

`rflow cancel` stops RustFlow from starting a task, or every task in a run, and
from accepting a late result. The `rflow run` that is running a cancelled
task stops its process within a few seconds, but that code may already have
had effects, so check what a cancelled task may already have done.

## Cancel one task

This `dag.py` runs `extract`, then `transform`, then `load`:

```python title="dag.py"
--8<-- "examples/guides/cancel/dag.py"
```

Start it, and while `extract` is still running, use a second terminal in the
same directory. Name the task exactly as `rflow inspect` shows it. Neither
command needs the source file:

```sh
rflow run dag.py --db run.sqlite
```

```sh
rflow inspect --db run.sqlite
rflow cancel transform --db run.sqlite
```

On PostgreSQL, use `--postgres` in place of `--db run.sqlite`; in a
[project](../automate/projects.md), `--target T` (`target="T"` in Python, with
`--project DIR` from outside the project). From Python,
call `rflow.local.cancel("transform", db="run.sqlite")`; it returns the
same answer as a dictionary. When the database holds several runs, add
`--run-id RUN` (`run_id=` in Python) to name one; `rflow cancel --run
--run-id RUN` cancels that whole run.

```sh
rflow cancel transform --run-id orders-2026-12-25 --target prod
rflow cancel --run-id orders-2026-12-25 --target prod    # the whole run
```

## Read the answer

The command prints what the database decided:

```json
{"found":true,"outcome":"cancelled_before_dispatch","route":"engine","run":"run-6e3848d081f8bd63913fe097565d4bd5","task":"transform","version":1}
```

| Outcome | What happened |
| --- | --- |
| `cancelled_before_dispatch` | The task had not started and never will. `inspect` reports it as `cancelled`. |
| `held_for_recovery` | The task had already started. `inspect` reports it as `held`. A late result is not accepted, and `resume` does not start it again. See [Resolve a held task](held-task.md). |
| `already_accepted` | The task had already finished. Its result is unchanged. |

When `extract` finishes, the run ends and exits `1`. `transform` is
`cancelled`, and `load`, which needs its result, is `upstream_failed`. Tasks
that do not depend on a cancelled task still run. Tasks that wait for a held
task stay `waiting` until the hold is resolved.

Cancelling the same task again returns the same answer. An unknown task name
prints `"found":false` with the outcome `not_found` and exits `1`. A database
that does not exist is refused with exit `2`; the command never creates one.

If the command fails, or you do not see its answer, inspect the database
before doing anything else. A missing answer does not mean the cancellation
was not saved.

## Cancel the whole run

```sh
rflow cancel --run --db run.sqlite
```

From Python, call `rflow.local.cancel_run(db="run.sqlite")`. Every task
that has not started is cancelled, every finished task keeps its result, and
every running task is held. After that, no task in the run can start. The
answer lists each task's outcome:

```json
{"found":true,"outcome":"partially_completed","route":"engine","run":"run-9d7d9851f760b82c8101bcee19365b5a","tasks":{"extract":"already_accepted","load":"cancelled_before_dispatch","transform":"cancelled_before_dispatch"},"version":1}
```

| Outcome | Meaning |
| --- | --- |
| `cancelled` | No task had started. |
| `partially_completed` | Some tasks had already finished; every other task never started. |
| `already_completed` | Every task had already finished. |
| `unresolved` | At least one task was running and is now held. Its code may already have had effects, and may still be running if its `rflow run` is gone. |

`rflow inspect` then reports `"cancel_requested":true` for the run. Repeating
the command returns the same answer and changes nothing.
