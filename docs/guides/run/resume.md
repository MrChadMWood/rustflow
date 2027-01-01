# Resume a run
<!-- generated: status resume -->
<!-- end generated: status resume -->

When a run stops before every task has finished, `rflow resume` continues it in
the same database and skips every task that already succeeded. Use it after the
runner exits, crashes or is stopped, as long as you still have the exact source
file the run started with. Repeating the original `rflow run` command continues
the run the same way; unlike `rflow resume`, it starts a new run when nothing
is left unfinished (see
[Run from a scheduler](../author/tasks.md#run-from-a-scheduler)).

## Example

Create `dag.py` in a fresh working directory:

```python title="dag.py"
--8<-- "examples/guides/resume/dag.py"
```

Start a run that stops after one task attempt, as if the runner had been
stopped:

```sh
rflow run dag.py --db run.sqlite --max-attempts 1
```

The command exits `1`. Read what the database holds:

```sh
rflow inspect --db run.sqlite
```

`rflow inspect` does not need `dag.py`, import your code or start any task.
`extract` has `succeeded` with value `21`; `double` and `unrelated` are
`ready` and have no attempt yet. A task whose attempt had started when the
runner stopped shows `running` until RustFlow decides that the attempt was
lost. Neither proves whether its code ran, so do not use `inspect` to decide
whether an external effect happened.

Continue the same run with the exact original source:

```sh
rflow resume dag.py --db run.sqlite
rflow inspect --db run.sqlite
```

- Tasks that are ready run, including branches unrelated to a failure or
  hold. Each consumer receives the results its predecessors already returned,
  with the same values and types. Tasks that succeeded do not run again: here
  `double` receives the stored `21` and returns `42`.
- Failed and [held](held-task.md) tasks do not run again. Tasks that need a
  failed task are `upstream_failed`; tasks that need a held task stay
  `waiting`.
- `rflow resume` exits `0` when every task has succeeded, `1` when the run is
  still incomplete (the report can still include new successes), and `2` when
  the command is refused.
- A changed source file is refused before any task starts, even if the task
  declarations look the same. To run changed code, start a new run with
  `rflow run`; the database keeps the earlier run beside it. You can also
  [rerun selected tasks](rerun.md) as a new run that reuses earlier results.

Without `--run-id`, `rflow resume` continues the one unfinished run of this
source. When every run of the source has finished, it prints the newest one's
report and starts nothing. When several runs of the source are unfinished, it
refuses with `ENGINE_RUNS_UNFINISHED` and names them: continue one with
`--run-id RUN` (`rflow runs list --db run.sqlite` lists them) or cancel the
others. `rflow inspect` and `rflow cancel` need `--run-id` as soon as the
database holds more than one run.

From Python, `rflow.local.resume("dag.py", db="run.sqlite")` returns the
report on success. It raises `LocalRunIncomplete`, with the report in
`.report`, when work remains, and `LocalCommandError` when the command is
refused.

For a workflow written in YAML, keep both original files and pass the manifest
again:

```sh
rflow resume tasks.py --yaml dag.yaml --db run.sqlite
```

A change to either file, even a comment, is refused.

On a PostgreSQL database, use `--postgres` in place of `--db run.sqlite` on
every command. The [command-line reference](../../reference/cli/resume.md) lists
every option.

## Add workers to a running DAG

To add capacity while the original `rflow run` is still going, start
`rflow resume` on the same database and run with the same source. Naming the
run with `--run-id` lets the second command find it:

```sh
rflow run dag.py --db shared.sqlite --run-id nightly --workers 1 &
rflow resume dag.py --db shared.sqlite --run-id nightly --workers 1
```

Start `rflow resume` after `rflow run` has created the run. Each command
registers its own worker, and both take ready tasks from the same queue. A
task already started by one is not started again by the other. Both wait for
the whole run and print the same final report. If the run already succeeded,
`resume` prints the stored report and starts nothing.

## What a runner crash cannot lose

RustFlow keeps run progress in the database, not in memory. A task's code
starts only after its claim is saved, and a result counts only once the
database has accepted it.

- Ready tasks that were waiting behind a running task have no attempt yet.
  After a crash they are still `ready`, and `resume` runs each of them once.
- Accepted results are kept as they were.
- A result that the task had returned but the database had not yet accepted
  is lost with the runner. It is never reported or passed on. By default the
  task is then [held](held-task.md) and its consumers keep waiting. Declare
  `loss_policy="retry_safe"` on a task whose code is safe to repeat, and it
  runs again instead.

## Resume a task that waits on purpose

A task can return a checkpoint and ask to be called again later, for example
to poll an external system without keeping a worker busy:

```python title="poll.py"
--8<-- "examples/guides/resume/poll.py"
```

```sh
rflow run poll.py --db poll.sqlite
# If that command was stopped while poll waited:
rflow inspect --db poll.sqlite
rflow resume poll.py --db poll.sqlite
```

The first call of `poll` returns `defer(...)`: its attempt ends, its worker
slot is free, and `rflow run` waits until the delay has passed. Then it calls
`poll` again with the saved checkpoint, and `downstream` receives `43`. If
the command is stopped while `poll` waits, `rflow inspect` reports `poll` as
`deferred`, with the time it becomes eligible in `eligible_at_ms`
(milliseconds since the Unix epoch), and `rflow resume` goes on: it runs any
other ready work and calls `poll` again at that time.

The checkpoint is bytes, at most 16 KiB, and the delay is 1 ms to 30 days.
A later call may defer again; each call receives the latest checkpoint. If
the runner is lost while the continuation runs, the task is held, unless you
also declare `loss_policy="retry_safe"` on it. Then the next resume calls it
again from the same saved checkpoint. In YAML, write
`deferral: checkpoint_v1` under the task.

Any task can defer this way, also one with inputs, such as
`def step(rows, *, checkpoint)`: every call receives the same inputs and the
latest checkpoint. Several tasks of one run can wait at once, and a task
after a waiting task starts when that task finishes. A task declared with
`once=` cannot defer. To start a job in another system and wait for it this
way, without submitting it twice after a lost runner, see
[Start an external job and wait for it](external-jobs.md).

## What can go wrong

| Message or state | Cause | Do |
| --- | --- | --- |
| refused before any task starts, exit 2 | the source file changed since the run started | Resume with the original file; to run changed code, start a new run or [rerun](rerun.md) selected tasks. |
| `ENGINE_RUNS_UNFINISHED` | several runs of the source are unfinished | Name one with `--run-id`; `rflow runs list` lists them. |
| a task stays `held` | its runner was lost while it ran | Resume never repeats it; [resolve the hold](held-task.md). |
| nothing runs, the report is printed | every run of the source has finished | Start a new run with `rflow run`, or `rflow run --new-run`. |

## Related

- [Retry failed tasks](retry.md) runs a task again after a failure.
- [Start an external job and wait for it](external-jobs.md) defers a task
  across runner stops.
- [How a run executes](../../concepts/execution.md) explains claims,
  leases and accepted results.
- [`rflow resume`](../../reference/cli/resume.md) lists every option.
