# Retry failed tasks
<!-- generated: status retry -->
<!-- end generated: status retry -->

A task can ask RustFlow to try it again by raising `RetryTask`, when it hits a
condition that is safe to retry, such as a source that is not ready yet. The
run waits out the delay and then runs the retry itself. The waiting retry is
saved in the database, so if the runner stops during the wait, `rflow resume`
picks it up.

## Example

Create `dag.py` in a fresh working directory:

```python title="dag.py"
--8<-- "examples/guides/retry/dag.py"
```

`retry={"delay_ms": 5000}` allows one retry, at least 5 seconds after a
failure that raised `RetryTask`. Other exceptions are final failures, unless
the policy [names their types](#retry-on-named-exception-types). Raise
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
[Task values and storage](../author/values.md)). If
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
[diagnostics reference](../../reference/diagnostics.md).

## Retry on named exception types

A task can also retry when its body raises an exception of a type you name,
without catching it and raising `RetryTask` yourself:

```python
@task(retry={"delay_ms": 1000, "max_retries": 3, "on": ["TimeoutError", "ConnectionError"]})
def fetch():
    ...
```

`on` lists 1 to 32 exception types. An exception the body raises, in the
task function or any call below it, is retried when its class or one of its
base classes is in the list; `ConnectionError` covers
`ConnectionResetError` and `ConnectionRefusedError`. Any other exception is
a final failure on that attempt, named by its class in `failure_message`
(the exception's text is not stored). `RetryTask` is always retried, with
or without `on`; without `on`, nothing else is.

Name each type so the worker can recognise it without importing anything:

- a builtin exception by its bare name: `"TimeoutError"`, `"OSError"`;
- any other class by a dotted path: the module that defines it and the
  class (`"requests.exceptions.ConnectionError"`,
  `"json.decoder.JSONDecodeError"`), or a module your task imported that
  re-exports it (`"json.JSONDecodeError"`, `"requests.ConnectionError"`).
  `f"{type(error).__module__}.{type(error).__qualname__}"` prints the
  defining path of an exception you have caught.

The plan checks each name's shape, not whether the class exists, so it
can name a package only the workers install. A bare name must be a builtin
subclass of `Exception`, so a typo such as `"HTTPError"` is refused with
`RETRY_ON_NAME` instead of never matching. A dotted name whose module the
attempt never imported matches nothing.

Only the raised exception's own classes count. An exception raised `from`
a listed one, or an `ExceptionGroup` holding listed ones, is retried only if
its own type is listed (`"ExceptionGroup"` retries every group). `Throttled`,
a resource's setup or cleanup failure, an error while importing the task
module, and `SystemExit` or `KeyboardInterrupt` keep their own outcomes even
under `"on": ["Exception"]`.

The list is part of the plan: changing it is a new revision, as changing
`delay_ms` is. The same retry count, backoff and jitter apply to every
retried failure, whichever type it was. A lost attempt is still
[held](held-task.md): a worker that disappears has raised nothing.

In YAML, quote the key, since a bare `on` is a YAML boolean:
`retry: {delay_ms: 1000, "on": [TimeoutError, ConnectionError]}`.

## What can go wrong

| Message or state | Cause | Do |
| --- | --- | --- |
| `"failure": "retryable"`, state `failed` | the retries are used up | Raise `max_retries`, or fix the condition. |
| `RETRY_MAX_RETRIES_RANGE` and the other `RETRY_*_RANGE` codes | a key is out of range | Use the ranges in the table above. |
| `RETRY_ON_NAME` | a bare name in `on` that is not a builtin exception | Use a dotted path for any other class. |
| `RETRY_ROUTE_RANGE` | a feature keeps the plan off the execution engine, where a task takes at most 3 retries of at most 60 seconds, without `max_delay_ms`, `jitter` or `on` | Narrow the policy, or drop that feature. |
| the task is `held`, not retried | its runner was lost, not its body failed | [Resolve the hold](held-task.md). |

## Related

- [Set deadlines and budgets](deadlines.md) bounds when and how long a task
  may run.
- [Resume a run](resume.md) continues a run whose runner stopped.
- [Loss, holds and recovery](../../concepts/recovery.md) explains why a
  retry is not a recovery from a lost runner.
