# Cancel one preview task

Use the installed Linux CPython preview wheel with cancellation support.
Select the **existing** store for the run and the **exact** task name shown by
`rflow inspect`. Neither command needs the DAG source or a running RustFlow
process. For SQLite, use the path to the existing database:

```sh
rflow inspect --db /path/to/run.sqlite
rflow cancel transform --db /path/to/run.sqlite
rflow inspect --db /path/to/run.sqlite
```

For local PostgreSQL, use the same connection environment as the original run
([Unix-socket setup](postgres-preview.md#install-run-and-inspect)):

```sh
rflow inspect --postgres
rflow cancel transform --postgres
rflow inspect --postgres
```

The Python equivalents are `rflow.local.cancel("transform", db="/path/to/run.sqlite")`
and `rflow.local.cancel("transform", postgres=True)`. Select exactly one
backend. The command refuses an absent preview run or unknown task rather than
creating a store or adding a task.

## Interpret the acknowledgement

A successful call acknowledges the native decision, for example:

```json
{"version":1,"task":"transform","disposition":"held"}
```

| Disposition | What happened |
| --- | --- |
| `cancelled_before_dispatch` | The task was not dispatched and will not start. Inspect reports `cancelled`. |
| `held` | The task has prior dispatch history. Inspect reports `held`; RustFlow will not accept a late result or rearm a cancelled scheduled retry on exact `resume`. |
| `already_accepted` | Acceptance won. The existing outcome is unchanged. |

Tasks that require success from a cancelled or held task are reported as
`blocked`. Work that does not depend on it can still complete. Cancellation
does not undo a running body's effects. The worker running the body learns
of the hold at its next lease renewal, within about two seconds, and kills
the body's process group; the body may have had external effects before then,
or may finish first, and no late value is accepted. A body whose worker is
gone keeps running unobserved. The original `rflow run` can exit `2` when its late result
is refused; inspect the retained report to distinguish a hold from an outcome.

If the CLI exits with an error, its acknowledgement is lost, or the SDK
raises `LocalCommandError`, **inspect the same store**. Not receiving an
acknowledgement does not establish that cancellation failed to commit. Neither
a hold nor a read failure is permission to rerun. This preview does not expose
physical stop, hold release, deliberate repeat, protected cancellation,
restore, or cross-host cancellation workflows.

## Cancel the whole run

To stop the rest of a scalar preview run, record a run-wide intent
on the same store:

```sh
rflow cancel --run --db /path/to/run.sqlite
rflow cancel --run --postgres
```

The SDK equivalent is `rflow.local.cancel_run(db=...)` or
`cancel_run(postgres=True)`. One native transaction records the intent and
applies the per-task decision above to every task. A task that never
started will not start. A completion that was already accepted is kept. A
dispatched task is held. After the intent, no task in the run can be
claimed or become ready again. The acknowledgement lists each task's winner:

```json
{"version":1,"scope":"run","outcome":"partially_completed","tasks":{"extract":"already_accepted","load":"cancelled_before_dispatch","transform":"cancelled_before_dispatch"}}
```

| Outcome | Meaning |
| --- | --- |
| `cancelled` | No task had been dispatched. This is the only completed cancellation. |
| `partially_completed` | Some completions won before the intent. Every other task never started. |
| `already_completed` | Every task had already been accepted. |
| `unresolved` | At least one dispatched task is held. Its body might have had effects, and might still be running if its worker is gone. |

`rflow inspect` reports `"cancel_requested":true` and each task's state; it
does not repeat the acknowledgement, so read the winners again with a repeated
`cancel --run`, which changes nothing. The original `rflow run` exits
nonzero unless every task had been accepted. Only the acknowledgement's
`outcome` distinguishes a completed cancellation (`cancelled`) from one that
some completions won (`partially_completed`). The run report's `state` is
`blocked` while a held dispatch keeps the run open, and it still counts
toward its flow's `max-active-runs`. When the cancel leaves a task held, the
acknowledgement adds `next`, which names `rflow recovery list` and
`rflow recovery resolve` (`--action abandon` settles a task you know did
nothing). Once settled it is
`cancelled` if the intent cancelled at least one task, and otherwise keeps
the run's own outcome.
Repeating `cancel --run`, or cancelling a single task afterwards, returns the
same winners and changes nothing. A task-level `exclusion_released`
disposition appears only in run reports. As with single-task cancellation,
an error or a lost acknowledgement does not prove the intent failed to
commit: inspect the store.

Run-wide cancellation covers the unconfigured scalar preview graph on SQLite
(format 99 and later) and dedicated PostgreSQL. It refuses a store holding invocations
outside the listed preview tasks, such as private named-return tasks, rather
than leave any of them runnable. It does not release holds; a running body
is stopped by its worker as for a single task.
