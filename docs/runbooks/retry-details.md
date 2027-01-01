# Resume a classified retry

Use the composed Linux CPython preview wheel containing retry support.
This walkthrough uses SQLite. The same commands work with a dedicated local
PostgreSQL database over a Unix socket: follow the [connection setup](postgres-preview.md#install-run-and-inspect)
and use `--postgres` instead of `--db run.sqlite` on **every** command.

## Opt in and classify a failure

Create `dag.py` in a fresh working directory after installing the wheel:

```python
from pathlib import Path

from rflow.local import RetryTask
from rflow.local import task


@task
def flag():
    return False


@task(inputs={"flag": "flag"}, retry={"delay_ms": 250})
def finish(flag):
    if not Path("ready").exists():
        raise RetryTask()
    if flag is not False:
        raise AssertionError("wrong retained input")
    return 42
```

The policy allows **one retry** after an explicit `RetryTask` failure. Raise
the exception only when repeating the task is safe; retry does not
undo effects. In this example the deliberate transient condition is a missing
file, detected before any task effect. Other exceptions are not classified as
retryable. If a worker exits abruptly without a usable result, the task remains
held even with a retry policy. A hold is not permission to try the task again.

## Run, inspect, and resume

From the same working directory, with `ready` absent and `run.sqlite` not yet
created:

```sh
rflow run dag.py --db run.sqlite --workers 2
rflow inspect --db run.sqlite
```

The first command exits `1`, leaving no runner waiting for the delay. The
`finish` row reports `retry_waiting` with `eligible_at_ms` (Unix epoch
milliseconds). The `flag` row has succeeded with value `false`. `rflow inspect`
does not take a source path or dispatch tasks; it reads the retained report and
returns `0` on a successful read.

When `eligible_at_ms` has arrived, make the condition ready and run a separate
command. Keep the original source bytes and the same store; a changed source
is refused before dispatch, even if the graph looks the same.

```sh
touch ready
rflow resume dag.py --db run.sqlite --workers 1
rflow inspect --db run.sqlite
```

`rflow resume` accepts one or two local workers. Before eligibility it returns
`1` without consuming the retry or changing its deadline. At or after eligibility
the retry receives the already accepted `False`, without rerunning `flag`. This
example then succeeds with `42` and exit `0`. If it raises `RetryTask` again,
the task fails with exit `1` and no further retry is scheduled. Use `resume`,
not a new `run`, for the existing store.

The equivalent SDK call is `rflow.local.resume("dag.py", db="run.sqlite", workers=1)`
or `rflow.local.resume("dag.py", postgres=True, workers=1)`. It returns the
report on success, raises `LocalRunIncomplete` with `.report` when work is still
waiting or ends in reported failure, and raises `LocalCommandError` on native
refusal.

For an [scalar YAML DAG](yaml-dag-details.md#opt-in-to-retry),
put the same literal policy under its producer instead of decorating the
function. Pass `--yaml` on run and resume (or `yaml=` in the SDK); the original
manifest bytes must match as well as the Python bytes. The policy is not
supported on YAML selected rerun or linked resume.

### Use a larger retry budget

Opt into more retries with, for example,
`retry={"delay_ms": 250, "max_retries": 3, "backoff": "exponential"}`.
`max_retries` counts retries **after** the initial attempt (1 to 10,000;
default one). `delay_ms` is 1 ms to 30 days (2,592,000,000 ms). `backoff` is
`"fixed"` (default) or `"exponential"`. The latter doubles the base delay for
each successive retry, up to `max_delay_ms` (1 ms to 30 days; 30 days when
omitted). `jitter`, a fraction from 0 to 1 in steps of 0.001 (default 0),
takes up to that fraction off each delay; the failed attempt fixes the amount.
The store records each classified failure and its chosen eligibility time.
Reopening or resuming early, or a runner that stops during a delay of hours,
does not consume a retry or recalculate that time. Once the budget is
exhausted, another `RetryTask` is a definitive failure. Each key out of range
is refused with its own code (`RETRY_DELAY_RANGE`, `RETRY_MAX_RETRIES_RANGE`,
`RETRY_MAX_DELAY_RANGE`, `RETRY_JITTER_RANGE`). `on` also retries the
exception types it names ([how names match](../guides/run/retry.md#retry-on-named-exception-types);
`RETRY_ON_NAME`).

Managed-object plans use the same scheduler. A retry can take already accepted
objects as arguments or accept a new managed return using the retained codec.
A failed input read, decode, encode, size check, or output write is a stage
failure even if codec code raised `RetryTask`. A
[linked object rerun](rerun-details.md#retry-tasks-inside-a-linked-object-rerun)
keeps each selected task's exact policy and pins the accepted epoch of each
retained producer. In an unconfigured object plan, retries
also share the plan with `all_done` joins and `deadline_at_ms` cutoffs; the
retried attempt that commits its object is the one a join or consumer reads.

Dedicated PostgreSQL applies the same bounded budget to unconfigured scalar
runs and to unconfigured object runs with a local artifact root or a
versioned S3 `--object-store`; there each attempt uploads its own object
version and only the accepted attempt's exact version is pinned.
Non-default policies are refused on raw bytes-artifact, materialization, and linked scalar rerun routes; a linked object
rerun keeps its source's bounded budget. A plan with a feature that still runs
without the execution engine takes at most 3 retries of at most 60 seconds,
without `max_delay_ms` or `jitter` (`RETRY_ROUTE_RANGE`). Uncertain loss still
does not authorize repetition.

### Set an absolute cutoff on a task

On an unconfigured scalar or managed-object SQLite or dedicated
PostgreSQL DAG, add `deadline_at_ms` to `@task`:

```python
@task(deadline_at_ms=1_800_000_000_000)
def finish():
    return 42
```

Replace the example integer with your cutoff in Unix epoch milliseconds. Use
a positive signed 64-bit integer literal. The
[scalar YAML equivalent](yaml-dag-details.md#set-an-absolute-task-deadline)
puts the same `deadline_at_ms` field under a producer. On SQLite, the same task
can declare `retry`, and the cutoff applies to the initial attempt and every
retry. PostgreSQL does not combine the cutoff with classified retry on the
same task. Use exact source on resume; restarting does not renew the cutoff
or move a stored retry eligibility time. The cutoff uses the local store's
wall clock, not elapsed time since a worker started.

At or after the cutoff no new attempt may claim the task, and a late result
cannot be accepted. `rflow inspect` reports `deadline_expired` with the original
`deadline_at_ms` for unclaimed work, including a waiting retry. This is not a
failure receipt, and required-success descendants stay blocked. A task that
was already dispatched but has no accepted result stays held; the cutoff does
not prove the absence of external effects. A result accepted before the cutoff
remains accepted. A body the runner itself stops at the cutoff is a `deadline`
failure even when that report reaches the store just after the cutoff: a busy
machine does not turn it into a hold. The Linux worker exchange may stop earlier
to leave time for acceptance, and its existing process-group limits still apply.

An exact resume of a deadline-bearing plan with no ready tasks and no
dispatches to finish or recover reports without registering workers,
even if multiple workers were requested. Ready work and outstanding dispatches
still use normal coordination and recovery; a native error remains exit 2.

Deadline-bearing plans cannot use artifact mode,
declared assets, materialization, linked rerun or linked resume. A scalar
plan cannot also declare `all_done`; an unconfigured managed-object plan with
`--artifact-root` can combine cutoffs with
[`all_done` joins](local-python-tasks-details.md#run-a-control-join-after-a-known-failure)
and retries, and its cutoffs apply to managed object acceptance as well. This does not add a run-wide deadline, remote cancellation, or a
relative task timeout.
