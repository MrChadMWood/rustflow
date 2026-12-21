# Retry failed tasks

A task can ask RustFlow to try it again later by raising `RetryTask`, when it
hits a condition that is safe to retry, such as a source that is not ready yet.
The retry waits in the database, so no process has to stay running while it
waits.

## Opt in on the task

Create `dag.py` in a fresh working directory:

```python
from pathlib import Path

from flow_sdk.local import RetryTask, task


@task
def flag():
    return False


@task(inputs={"flag": "flag"}, retry={"delay_ms": 250})
def finish(flag):
    if not Path("ready").exists():
        raise RetryTask()
    if flag is not False:
        raise AssertionError("wrong input")
    return 42
```

`retry={"delay_ms": 250}` allows one retry, at least 250 ms after a failure
that raised `RetryTask`. Other exceptions are final failures. Raise
`RetryTask` only when running the task again is safe: a retry does not undo
anything the failed attempt already did.

A retry is not a recovery from a lost runner. If the worker disappears while
the task runs, the task is [held](held-task.md), even with a retry policy.

## Run, inspect and resume

With no `ready` file and no `run.sqlite`:

```sh
flow run dag.py --db run.sqlite --workers 2
flow inspect --db run.sqlite
```

The run exits `1` and does not wait for the delay. `finish` reports
`retry_waiting` with `eligible_at_ms`, the time the retry becomes eligible in
milliseconds since the Unix epoch. `flag` has succeeded with value `false`.

Once that time has passed, make the condition ready and resume with the same
source and database:

```sh
touch ready
flow resume dag.py --db run.sqlite --workers 1
flow inspect --db run.sqlite
```

The retry receives the stored `False` without running `flag` again, returns
`42`, and the command exits `0`. A resume before the eligible time exits `1`
and does not use up the retry. If the retry raises `RetryTask` again, the task
fails and nothing more is scheduled.

From Python, use `flow_sdk.local.resume("dag.py", db="run.sqlite", workers=1)`.
It raises `LocalRunIncomplete`, with the report in `.report`, while the retry
is still waiting or after a final failure.

In YAML, put the same `retry:` mapping under the task's entry in the manifest
and pass `--yaml dag.yaml` on run and resume.

## Allow more than one retry

On SQLite, a task can allow up to three retries, with a fixed or doubling
delay:

```python
@task(retry={"delay_ms": 250, "max_retries": 3, "backoff": "exponential"})
def load():
    ...
```

`max_retries` counts the retries after the first attempt (1 to 3, default 1).
`backoff` is `"fixed"` (the default) or `"exponential"`, which doubles the
delay for each retry, up to 60 seconds. The database records each failure and
its next eligible time; resuming early does not use up a retry or move that
time. Once the retries are used up, another `RetryTask` is a final failure.

## Set a deadline on a task

`deadline_at_ms` sets an absolute cutoff, in milliseconds since the Unix
epoch, after which the task may not start or be accepted:

```python
@task(deadline_at_ms=1_800_000_000_000)
def finish():
    return 42
```

After the cutoff, `flow inspect` reports `deadline_expired` for a task that had
not started, including one waiting for a retry, and tasks that need it stay
blocked. A task that had already started but has no accepted result is
[held](held-task.md): the cutoff does not prove that its effects did not
happen. Resuming does not move the cutoff. On SQLite the same task can also
declare `retry`; the cutoff then applies to every attempt.

Some feature combinations are refused with a deadline; the
[diagnostics reference](../reference/diagnostics.md) lists them.
