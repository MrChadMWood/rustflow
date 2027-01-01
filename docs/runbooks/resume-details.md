# Resume a DAG after local runner loss

Use the composed Linux CPython preview wheel with resume support.
For a database copy rather than a runner restart, follow
[local database recovery](recovery.md).
To run tasks on workers of several nodes, use a
[shared deployment](../guides/deploy/shared-deployment.md) instead.
This runbook uses SQLite. For a dedicated local PostgreSQL database over a
Unix socket, follow the [connection setup](postgres-preview.md#install-run-and-inspect)
and use `--postgres` instead of `--db run.sqlite` on every command. Keep the
original trusted source bytes, store, working directory, and task dependencies.

## Inspect and continue the retained run

Start a DAG with `rflow run dag.py --db run.sqlite`, using a fresh
store. No `retry=` policy is needed for continuation. A new run registers the
whole bounded DAG before any task dispatch. If setup was interrupted before
registration, the store can be empty: there is no run to resume. Use a new
fresh store for a new `run`; do not adopt or patch incomplete state.

After the original coordinator exits, read the retained report:

```sh
rflow inspect --db run.sqlite
```

Inspection does not need `dag.py`, import any source, or dispatch tasks. A
`pending` row by itself does not prove the body has never started: an in-flight
claim can also appear as `pending`. Do not use inspection to infer that a body
stopped or that an external effect did or did not happen.

With the exact original source available, continue the same run:

```sh
rflow resume dag.py --db run.sqlite --workers 1
rflow inspect --db run.sqlite
```

- Eligible queued work runs, including branches unrelated to an unresolved
  hold or failure. A consumer gets the already accepted predecessor values,
  including exact `False`, `None`, and signed 64-bit integers. Successful tasks
  do not rerun.
- Held or terminally failed tasks do not rerun; tasks requiring their success
  stay blocked. A hold fences native acceptance, not physical execution or
  external effects. See [named cancellation](cancel-details.md).
- An authored [checkpoint deferral](#resume-an-authored-checkpoint) returns
  the exact checkpoint to its continuation; resume runs independent ready
  tasks and waits for the wake.
- `resume` returns `0` if all tasks succeeded, `1` with a usable report if the
  run is incomplete, or `2` on refusal. An incomplete report can still include
  new successes. Changed source is refused before worker registration or task
  dispatch, even if its static declarations match. Do not use `resume` for a
  code fix or a new revision.

### Add workers to a running DAG

An unconfigured run uses default shared mode: any compatible worker may claim
any ready task. To add capacity while the original `rflow run` is still
executing, start the same `resume` command (or `rflow.local.resume`) on the
same store with the exact source and, for object graphs, the same
`--artifact-root`. No route, pool or worker name is needed.

```sh
rflow run dag.py --db run.sqlite --workers 1 &
rflow resume dag.py --db run.sqlite --workers 1
```

Each participant registers a fresh worker incarnation (automatic workers share
the default logical name) and claims ready tasks through the same per-task
claims. Bodies already admitted elsewhere are not claimed again, so every body
runs once. A joiner can consume built-in JSON objects and named JSON slots
produced by another participant. Every participant waits for the whole run
and returns the same final report. A `resume` after every task has succeeded
returns the retained report without registering a worker. Workers on other
nodes join a [shared deployment](../guides/deploy/shared-deployment.md#run-workers) with
`rflow worker`.

### What a runner crash cannot lose

The local runner keeps no progress only in memory, on SQLite or PostgreSQL.
Each worker reads a bounded page of ready tasks from the store, claims one task
at a time and reads readiness again after every attempt. It does not prefetch
claims or batch results. A body starts only after its claim has been committed.
A success is reported, passed to a consumer or shown by `inspect` only after its
acceptance has been committed.

- Ready tasks waiting behind a running body have no attempt. After a crash
  they are still `pending` and `resume` runs each of them once.
- Accepted results keep their original receipts.
- A result that is not yet accepted is lost with the runner, even if the body
  had already returned it. It is never reported or passed to a consumer. By
  default its attempt is held after the lease expires, and its consumers are
  blocked; with an explicit
  [`retry_safe` loss policy](recovery.md#resume-after-runner-loss)
  the task runs again under a new committed attempt.

For a linked target created by `rflow rerun`, use
[`rflow resume-linked`](rerun-details.md#continue-a-linked-target-after-runner-exit)
instead. `resume` deliberately refuses linked targets.

For an [task YAML run](yaml-dag-details.md), keep the exact original
implementation **and** manifest bytes. Use
`rflow resume tasks.py --yaml dag.yaml --db run.sqlite` or add `yaml="dag.yaml"`
to the SDK call below. A change in either file is refused by the same native
plan check before task dispatch, even if the displayed graph is unchanged.
For [YAML JSON](yaml-dag-details.md#pass-a-json-result-by-name), also
pass the original `--artifact-root`. YAML resume does not support linked repair.

The SDK equivalent is `rflow.local.resume("dag.py", db="run.sqlite", workers=1)`
or `rflow.local.resume("dag.py", postgres=True, workers=1)`. It returns the
report on success, raises `LocalRunIncomplete` with `.report` on an incomplete
run, and raises `LocalCommandError` on native refusal. A [classified retry](retry-details.md)
is a separate opt-in policy; this journey does not depend on it. SQLite
[selected rerun](rerun-details.md) is a separate command that creates a linked
revision rather than changing this one. Hold resolution, protected operations,
and cross-host continuation are out of scope.

## Resume an authored checkpoint

On SQLite, PostgreSQL or a [shared deployment](../guides/deploy/shared-deployment.md), any
task can return a durable checkpoint and release its worker slot. Save this
trusted example as `poll.py`:

```python
from rflow.local import defer, task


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
rflow run poll.py --db poll.sqlite
# If the run command was stopped while poll waited:
rflow inspect --db poll.sqlite
rflow resume poll.py --db poll.sqlite
```

To [declare the same checkpoint in YAML](yaml-dag-details.md#defer-a-task),
use `deferral: checkpoint_v1` with an unadorned `def poll(*, checkpoint)`
and pass `--yaml dag.yaml` on run and resume.

For PostgreSQL, use `--postgres` in place of `--db poll.sqlite` for all
three commands, with the same [dedicated socket configuration](postgres-preview.md)
and database. In the SDK, use `postgres=True`.

The first segment's attempt ends `deferred`: the execution engine stores the
checkpoint bytes and the wake (the delay after the body asked) with the run,
and the worker slot is free. `rflow run` runs other ready work and waits for
the wake; then a worker calls the body again with exactly those bytes, and
the successful continuation releases the dependent with value `43`. Stopped
while the task waits, the run stays active: `rflow inspect` reports
`state: deferred` with the wake as `eligible_at_ms`, never the checkpoint
bytes, and `rflow resume`, with the original source and, for YAML, the
original manifest, goes on and waits for the wake. The corresponding SDK
calls are `rflow.local.run`, `inspect`, and `resume`.

The checkpoint is bytes, at most 16 KiB, and the delay is 1 ms to 30 days.
Each later dispatch may defer again and receives the task's pinned inputs
and the latest committed checkpoint; a classified retry after a deferral
receives them too, on SQLite and PostgreSQL. Any task may defer, including a
task with data inputs, `after`, a trigger rule, assets, partitions or a
[named limit](local-limits.md), and several tasks of one run may wait at
once. A deferred task keeps its named-limit slot until it finishes. A
once-only task cannot defer (`CHECKPOINT_WITH_ONCE`). A lost
continuation is held by default; to
[re-enter the committed checkpoint](#re-enter-a-checkpoint-after-losing-its-continuation)
instead, declare `loss_policy="retry_safe"` on the deferring task.
Cancellation can end a waiting continuation, and any absolute cutoff still
applies: a wake at or after the task's `deadline_at_ms` is refused and the
attempt fails. A run whose task waits is kept by retention
(`deferred_task` in `rflow retention explain`). A SQLite deployment whose
task waits can be copied, validated and activated under a new incarnation
with [`rflow restore`](recovery.md); the activated copy's resume re-enters
the retained checkpoint.

### Re-enter a checkpoint after losing its continuation

By default, an expired continuation is held for an operator; it never starts
the task from the beginning. If the code after the checkpoint is safe to run
again from the same checkpoint, declare it on the task:

```python
@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def poll(*, checkpoint):
    ...
```

After a continuation's lease expires, the next resume (or any live worker of
the deployment) fences the lost attempt as `expired` and re-enters the same
committed checkpoint bytes on a new epoch and fence. The lost attempt can no
longer renew, defer or publish, and the task is accepted at most once.
Expiry does not stop the old process or undo its effects.

This contract covers only the continuation. A first segment lost before it
committed a checkpoint stays held, because it has committed nothing to
re-enter; put work that is safe to restart in a separate `retry_safe` task
before the checkpoint task, or in the same task before it defers for the
first time only if repeating it is harmless. As on any task, the declaration
cannot be combined with `deadline_at_ms`; a `retry` policy beside it retries
classified failures of a continuation from the same checkpoint.
