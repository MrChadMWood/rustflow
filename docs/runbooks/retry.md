# Retry failed tasks

A task can ask RustFlow to try it again by raising `RetryTask`, when it hits a
condition that is safe to retry, such as a source that is not ready yet. The
run waits out the delay and then runs the retry itself. The waiting retry is
saved in the database, so if the runner stops during the wait, `rflow resume`
picks it up.

## Opt in on the task

Create `dag.py` in a fresh working directory:

```python title="dag.py"
--8<-- "examples/guides/retry/dag.py"
```

`retry={"delay_ms": 5000}` allows one retry, at least 5 seconds after a
failure that raised `RetryTask`. Other exceptions are final failures. Raise
`RetryTask` only when running the task again is safe: a retry does not undo
anything the failed attempt already did.

A retry is not a recovery from a lost runner. If the runner disappears while
the task runs, the task is [held](held-task.md), even with a retry policy.

## Run it

With no `ready` file and no `run.sqlite`, start the run:

```sh
rflow run dag.py --db run.sqlite
```

`flag` succeeds, and the first attempt of `finish` raises `RetryTask`. The run
keeps going and waits 5 seconds before it tries `finish` again. Make the
condition ready during that wait, from a second terminal in the same
directory:

```sh
touch ready
```

The retry receives the stored `False` without running `flag` again and
returns `42`. The run exits `0`. `rflow inspect` prints the same report, and
its `finish` entry shows the two attempts:

```sh
rflow inspect --db run.sqlite
```

```json
{"attempts":2,"failure":"retryable","outputs":{"return":{"codec_contract":"sha256:acf9c513bac95320dc0f68903484b4795af6c8a727b8325e07a6e4960d28b98d","digest":"sha256:73475cb40a568e8da8a045ced110137e159f890ac4da883b6b17dc651b3a8049","representation":"inline","size":2}},"retries_used":1,"state":"succeeded","trigger_rule":"all_success","value":42}
```

`failure` names how the earlier attempt failed; `state` is the outcome;
`outputs` describes the stored return value (see
[Task values and storage](values-and-storage.md)). If
the retry raises `RetryTask` again, nothing more is scheduled: `finish` is
`failed` with `"failure":"retryable"`, and the run exits `1`.

From Python, `rflow.local.run("dag.py", db="run.sqlite")` returns the
report once the task has succeeded. It raises `LocalRunIncomplete`, with the
report in `.report`, after a final failure.

In YAML, put the same `retry:` mapping under the task's entry in the manifest.

## If the runner stops while a retry waits

The waiting retry stays in the database. `rflow inspect` reports the task as
`retry_wait`, with `eligible_at_ms`, the time the retry may start in
milliseconds since the Unix epoch. Its `finish` entry looks like this:

```json
{"attempts":1,"eligible_at_ms":1797842756336,"failure":"retryable","failure_class":"retryable","failure_message":"rflow.local.RetryTask: rflow.local.RetryTask","retries_used":1,"state":"retry_wait","trigger_rule":"all_success"}
```

Resume the run with the same source and database:

```sh
rflow resume dag.py --db run.sqlite
```

`rflow resume` waits until `eligible_at_ms` if that time has not come yet,
then runs the retry. Resuming does not use up a retry or move its time.

## Allow more retries, longer delays and jitter

A task can allow more than one retry, with a fixed or doubling delay. This
task retries three times, after 250, 500 and 1,000 ms:

```python
@task(retry={"delay_ms": 250, "max_retries": 3, "backoff": "exponential"})
def load():
    ...
```

A task can also allow up to 10,000 retries, wait up to 30 days between them,
cap the doubled delay and spread its retries with jitter:

```python
@task(retry={
    "delay_ms": 7_200_000,      # 2 hours
    "max_retries": 20,
    "backoff": "exponential",
    "max_delay_ms": 86_400_000,  # never wait more than a day
    "jitter": 0.25,
})
def load():
    ...
```

| Key | Values | Default | Meaning |
| --- | --- | --- | --- |
| `delay_ms` | 1 to 2,592,000,000 (30 days) | required | The wait before the first retry |
| `max_retries` | 1 to 10,000 | 1 | Retries after the first attempt |
| `backoff` | `"fixed"`, `"exponential"` | `"fixed"` | `"exponential"` doubles the delay for each retry |
| `max_delay_ms` | 1 to 2,592,000,000 | 30 days | The longest delay after backoff |
| `jitter` | 0 to 1, in steps of 0.001 | 0 | Up to this fraction of each delay is taken off |

The database records each failure and when the next retry may start. Jitter
is chosen once for each failed attempt, so stopping the runner, resuming or
replaying that failure keeps the same time. Once the retries are used up,
another `RetryTask` is a final failure. A value out of range is refused before
anything runs, with a code that names the key, such as
`RETRY_MAX_RETRIES_RANGE`; see the
[diagnostics reference](../reference/diagnostics.md).

Some features still run a plan without the execution engine. In such a plan a
task takes at most 3 retries of at most 60 seconds each, without
`max_delay_ms` or `jitter`; a wider policy is refused with
`RETRY_ROUTE_RANGE`.

## Set a deadline on a task

`deadline_at_ms` sets an absolute cutoff, in milliseconds since the Unix
epoch, after which the task may not start or finish:

```python
@task(deadline_at_ms=1_800_000_000_000)
def finish():
    return 42
```

A task that reaches its cutoff fails with `"failure":"deadline"`, and the
tasks that need it are `upstream_failed`:

- A task that has not started by the cutoff never starts.
- A task that is still running at the cutoff is stopped just before it. As
  with any failure, this does not undo what the task already did.
- A retry that could only start after the cutoff is not scheduled; the
  failure is final at once.

If no runner is active when the cutoff passes, `rflow inspect` keeps showing
the task as it was; the next `rflow resume` records the deadline failure.
Resuming does not move the cutoff. On SQLite the same task can also declare
`retry`; the cutoff then applies to every attempt.

Some feature combinations are refused with a deadline; the
[diagnostics reference](../reference/diagnostics.md) lists them.
