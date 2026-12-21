# Resume a run

When a run stops before every task has finished, `flow resume` continues it in
the same database and skips every task that already succeeded. Use it after the
runner exits, crashes or is stopped, as long as you still have the exact source
file the run started with.

## Inspect, then resume

Start a run with a fresh database:

```sh
flow run dag.py --db run.sqlite
```

After the runner has exited, read what the database holds:

```sh
flow inspect --db run.sqlite
```

`flow inspect` does not need `dag.py`, import your code or start any task. A
`pending` task has not been accepted yet. That does not prove its code never
started, so do not use `inspect` to decide whether an external effect
happened.

Continue the same run with the exact original source:

```sh
flow resume dag.py --db run.sqlite --workers 1
flow inspect --db run.sqlite
```

- Queued tasks run, including branches unrelated to a failure or hold. Each
  consumer receives the results its predecessors already returned, with the
  same values and types. Tasks that succeeded do not run again.
- Failed and [held](held-task.md) tasks do not run again, and tasks that need
  their success stay blocked.
- `flow resume` exits `0` when every task has succeeded, `1` when the run is
  still incomplete (the report can still include new successes), and `2` when
  the command is refused.
- A changed source file is refused before any task starts, even if the task
  declarations look the same. To run changed code, start a new run with a
  fresh database, or [rerun selected tasks](rerun.md) with a body-only repair.

From Python, `flow_sdk.local.resume("dag.py", db="run.sqlite", workers=1)`
returns the report on success. It raises `LocalRunIncomplete`, with the report
in `.report`, when work remains, and `LocalCommandError` when the command is
refused.

For a workflow written in YAML, keep both original files and pass the manifest
again:

```sh
flow resume tasks.py --yaml dag.yaml --db run.sqlite
```

A change to either file, even a comment, is refused.

On a PostgreSQL database, use `--postgres` in place of `--db run.sqlite` on
every command. The [command-line reference](../reference/cli/resume.md) lists
every option.

## Add workers to a running DAG

To add capacity while the original `flow run` is still going, start
`flow resume` on the same database with the same source:

```sh
flow run dag.py --db run.sqlite --workers 1 &
flow resume dag.py --db run.sqlite --workers 1
```

Each command registers its own worker, and both take ready tasks from the
same queue. A task already started by one is not started again by the other.
Both wait for the whole run and print the same final report. If the run
already succeeded, `resume` prints the stored report and starts nothing.

## What a runner crash cannot lose

RustFlow keeps run progress in the database, not in memory. A task's code
starts only after its claim is saved, and a result counts only once the
database has accepted it.

- Ready tasks that were waiting behind a running task have no attempt yet.
  After a crash they are still `pending`, and `resume` runs each of them once.
- Accepted results are kept as they were.
- A result that the task had returned but the database had not yet accepted
  is lost with the runner. It is never reported or passed on. By default the
  task is then [held](held-task.md) and its consumers stay blocked. Declare
  `loss_policy="retry_safe"` on a task whose code is safe to repeat, and it
  runs again instead.

## Resume a task that waits on purpose

A task can return a checkpoint and ask to be called again later, for example
to poll an external system without keeping a worker busy:

```python
from flow_sdk.local import defer, task


@task(deferral="checkpoint_v1")
def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=3000, checkpoint=b'{"cursor":7}')
    assert checkpoint == b'{"cursor":7}'
    return 42


@task(inputs={"value": "poll"})
def downstream(value):
    return value + 1
```

```sh
flow run poll.py --db poll.sqlite
flow inspect --db poll.sqlite
# At or after the reported eligible_at_ms:
flow resume poll.py --db poll.sqlite
```

The first run reports `poll` as `deferred`, with the time it becomes eligible
in `eligible_at_ms` (milliseconds since the Unix epoch). A resume after that
time calls `poll` again with the saved checkpoint, and `downstream` receives
`43`. A resume before that time runs any other ready work and leaves `poll`
waiting.

The checkpoint is one JSON object of at most 2,048 bytes, and the delay is
1 to 60,000 ms. Only the first call of a task may defer. If the runner is lost
while the continuation runs, the task is held, unless you also declare
`loss_policy="retry_safe"` on it. Then the next resume calls it again from the
same saved checkpoint. In YAML, write `deferral: checkpoint_v1` under the
task.

## What resume does not do

- It does not apply a code change. Use [rerun](rerun.md) for that.
- It does not repeat a held task. See [Resolve a held task](held-task.md).
- It does not continue a linked run made by `flow rerun`; use
  `flow resume-linked` for that.
