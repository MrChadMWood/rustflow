# Resume an ordinary DAG after local runner loss

Use the composed Linux CPython preview wheel with ordinary resume support.
For a database copy rather than a runner restart, follow
[local database recovery](ordinary-recovery.md).
For a run with configured task placement, use the
[placement-specific resume procedure](ordinary-placement.md).
This runbook uses SQLite. For a dedicated local PostgreSQL database over a
Unix socket, follow the [connection setup](postgres-preview.md#install-run-and-inspect)
and use `--postgres` instead of `--db run.sqlite` on every command. Keep the
original trusted source bytes, store, working directory, and task dependencies.

## Inspect and continue the retained run

Start an ordinary DAG with `flow run dag.py --db run.sqlite`, using a fresh
store. No `retry=` policy is needed for continuation. A new run registers the
whole bounded DAG before any task dispatch. If setup was interrupted before
registration, the store can be empty: there is no run to resume. Use a new
fresh store for a new `run`; do not adopt or patch incomplete state.

After the original coordinator exits, read the retained report:

```sh
flow inspect --db run.sqlite
```

Inspection does not need `dag.py`, import any source, or dispatch tasks. A
`pending` row by itself does not prove the body has never started: an in-flight
claim can also appear as `pending`. Do not use inspection to infer that a body
stopped or that an external effect did or did not happen.

With the exact original source available, continue the same run:

```sh
flow resume dag.py --db run.sqlite --workers 1
flow inspect --db run.sqlite
```

- Eligible queued work runs, including branches unrelated to an unresolved
  hold or failure. A consumer gets the already accepted predecessor values,
  including exact `False`, `None`, and signed 64-bit integers. Successful tasks
  do not rerun.
- Held or terminally failed tasks do not rerun; tasks requiring their success
  stay blocked. A hold fences native acceptance, not physical execution or
  external effects. See [named cancellation](ordinary-cancel.md).
- In an unconfigured scalar Python SQLite DAG, an authored
  [checkpoint deferral](#resume-an-authored-checkpoint) returns
  the exact checkpoint to a due continuation. An early resume returns
  incomplete while independent tasks can still proceed.
- `resume` returns `0` if all tasks succeeded, `1` with a usable report if the
  run is incomplete, or `2` on refusal. An incomplete report can still include
  new successes. Changed source is refused before worker registration or task
  dispatch, even if its static declarations match. Do not use `resume` for a
  code fix or a new revision.

### Add workers to a running DAG

An unconfigured run uses default shared mode: any compatible worker may claim
any ready task. To add capacity while the original `flow run` is still
executing, start the same `resume` command (or `flow_sdk.local.resume`) on the
same store with the exact source and, for object graphs, the same
`--artifact-root`. No route, pool or worker name is needed.

```sh
flow run dag.py --db run.sqlite --workers 1 &
flow resume dag.py --db run.sqlite --workers 1
```

Each participant registers a fresh worker incarnation (automatic workers share
the default logical name) and claims ready tasks through the same per-task
claims. Bodies already admitted elsewhere are not claimed again, so every body
runs once. A joiner can consume built-in JSON objects and named JSON slots
produced by another participant. Every participant waits for the whole run
and returns the same final report. A `resume` after every task has succeeded
returns the retained report without registering a worker. On PostgreSQL,
nodes on other hosts join the same way through a host-local socket relay
(see the [PostgreSQL limits](postgres-preview.md#limits)).
For a configured run, add a profile in a complete replacement placement
instead (see [local placement](ordinary-placement.md#activate-placement)).

Installed verification (R32-WP01):
`python3 -B tests/installed/ordinary_shared_join.py WHEEL`, and again with
`--postgres` for a disposable PostgreSQL 16 socket.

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
  [`retry_safe` loss policy](ordinary-recovery.md#resume-after-ordinary-runner-loss)
  the task runs again under a new committed attempt.

For a linked target created by `flow rerun`, use
[`flow resume-linked`](ordinary-rerun.md#continue-a-linked-target-after-runner-exit)
instead. Ordinary `resume` deliberately refuses linked targets.

For an [ordinary YAML run](ordinary-yaml.md), keep the exact original
implementation **and** manifest bytes. Use
`flow resume tasks.py --yaml dag.yaml --db run.sqlite` or add `yaml="dag.yaml"`
to the SDK call below. A change in either file is refused by the same native
plan check before task dispatch, even if the displayed graph is unchanged.
For a YAML DAG using [configured placement](ordinary-yaml.md#explain-and-configure-placement),
add the complete replacement `--placement FILE` with the current `expected_revision`.
For [YAML JSON](ordinary-yaml.md#pass-an-ordinary-json-result-by-name), also
pass the original `--artifact-root`. YAML resume does not support linked repair.

The SDK equivalent is `flow_sdk.local.resume("dag.py", db="run.sqlite", workers=1)`
or `flow_sdk.local.resume("dag.py", postgres=True, workers=1)`. It returns the
report on success, raises `LocalRunIncomplete` with `.report` on an incomplete
run, and raises `LocalCommandError` on native refusal. A [classified retry](ordinary-retry.md)
is a separate opt-in policy; this journey does not depend on it. SQLite
[selected rerun](ordinary-rerun.md) is a separate command that creates a linked
revision rather than changing this one. Hold resolution, protected operations,
and cross-host continuation are out of scope.

## Resume an authored checkpoint

With stock Linux SQLite or a dedicated PostgreSQL Unix-socket database, one
scalar root can return a durable checkpoint and release
its worker slot. Save this trusted example as `poll.py`:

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

To [declare the same checkpoint in YAML](ordinary-yaml.md#defer-one-ordinary-scalar-root),
use `deferral: checkpoint_v1` with an unadorned `def poll(*, checkpoint)`
and pass `--yaml dag.yaml` on run and resume.

For PostgreSQL, use `--postgres` in place of `--db poll.sqlite` for all
three commands, with the same [dedicated socket configuration](postgres-preview.md)
and database. In the SDK, use `postgres=True`.

The waiting report includes `status: deferred` and the absolute
`eligible_at_ms`; it never includes checkpoint bytes. Resume uses the original
source and, for YAML, the original manifest. A successful continuation in the
Python example releases the dependent with value `43`.
The corresponding SDK calls are `flow_sdk.local.run`, `inspect`, and `resume`.

Use one canonical JSON object in at most 2,048 bytes and a delay of 1–60,000 ms.
Only the first dispatch may defer. A lost continuation is held by default;
to [re-enter the committed checkpoint](#re-enter-a-checkpoint-after-losing-its-continuation)
instead, declare `loss_policy="retry_safe"` on the checkpoint root. SQLite classified retries after deferral
keep the same checkpoint and use their own eligibility times. The dedicated
PostgreSQL checkpoint route requires a scalar DAG without classified retry
or RetrySafe, typed configuration, or an artifact store. Cancellation can
end a waiting continuation. Unconfigured scalar runs support one or
two local workers, and any original absolute cutoff still applies.

For [configured placement](ordinary-placement.md#activate-placement),
pass `--placement placement.json` on run and a replacement with the current
`expected_revision` on resume. Keep the exact source, any YAML manifest, and bound task
requirements. Early replacement leaves the deferred task at its original wake;
independent eligible tasks can still run. The checkpoint's writer retains its
original placement revision. A due continuation needs a fresh native attempt
under the currently accepted placement policy. Uncertain loss holds the
continuation. On SQLite, deferral does not charge the one fixed retry available
on the configured route. Absolute `deadline_at_ms` and extended retry remain
unconfigured-only for scalar tasks. A run whose continuation is accepted or
still waiting, with all other work settled or queued, can be
[copied and, without an absolute cutoff, activated](ordinary-recovery.md#copy-and-activate-a-scalar-checkpoint-cut).
Live, held, cancelled and incomplete checkpoint histories do not qualify.

If the SQLite run report was lost, use `flow inspect --db ...` to check
the retained status before choosing what to do next. A `deferred` result
retains the original checkpoint and wake time. Use `resume`, with the
original source and verified inputs, to continue from that checkpoint.

On dedicated socket PostgreSQL, configured checkpoint tasks use separate
command, renewal, acceptance and readback connections. If the first
checkpoint's acknowledgement is lost, the runner retires that worker and
can report the original checkpoint only after exact readback. A miss is
inconclusive and cannot authorize replay: an unresolved attempt holds on
expiry, while a confirmed checkpoint grants no dispatch without a new due
claim by a currently eligible worker.

### Re-enter a checkpoint after losing its continuation

By default, an expired continuation is held for an operator; it never starts
the task from the beginning. If the code after the checkpoint is safe to run
again from the same checkpoint, declare it on the root:

```python
@task(deferral="checkpoint_v1", loss_policy="retry_safe")
def poll(*, checkpoint):
    ...
```

After a continuation's lease expires, the next resume fences the lost attempt
as `expired` and re-enters the same committed checkpoint bytes, and any
decoded object inputs from their original receipts, on a new epoch and fence.
This route is for Python-authored tasks. The lost
attempt can no longer renew, defer or publish, and the task is accepted at most
once. Expiry does not stop the old process or undo its effects.

This contract covers only the continuation. A first segment lost before it
committed a checkpoint stays held. At most two re-entries follow the first
continuation (epoch 4); a later loss is held. The declaration cannot be
combined with `retry` or `deadline_at_ms`, and no other task in the plan may
declare `loss_policy`. It is supported on SQLite for a scalar root, with or
without [configured placement](ordinary-placement.md#activate-placement), for
a configured custom-object checkpoint consumer, and on dedicated PostgreSQL
for a scalar root or a configured custom-object checkpoint consumer with a
local artifact root. Each configured object re-entry needs a replacement
placement revision. Unconfigured object checkpoints, and PostgreSQL object
checkpoints on an S3 object store, refuse the declaration. A first segment is held rather
than restarted because it has committed nothing to re-enter; put work that
is safe to restart in a separate `retry_safe` task before the checkpoint
task. A scalar history with re-entered continuations can be
[copied, validated and activated](ordinary-recovery.md#copy-and-activate-a-scalar-checkpoint-cut)
like any other checkpoint cut, on both stores.

## Verify the exact wheel

From the matching checkout, pass the composed wheel from outside the checkout:

```sh
python3 -B tests/installed/ordinary_resume.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_resume.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_postgres_deferral.py /absolute/path/to/preview.whl --placed
python3 -B tests/installed/ordinary_postgres_deferral.py /absolute/path/to/preview.whl --yaml --placed
python3 -B tests/installed/ordinary_postgres_deferral.py /absolute/path/to/preview.whl --reentry
python3 -B tests/installed/ordinary_objects.py /absolute/path/to/preview.whl --placed-custom-checkpoint-worker-loss
python3 -B tests/installed/ordinary_objects.py /absolute/path/to/preview.whl --placed-custom-checkpoint-worker-loss --postgres
```

Both invocations install offline in fresh venvs and run outside the checkout.
The PostgreSQL variant starts its own socket-only PG16 server from the cached
`postgres:16.4` Docker image. The test requires Linux procfs and PID file descriptor
support. Its one-worker fixture gates a running body, requests a hold through
public `flow cancel`, and kills only the installed native coordinator before
releasing the gate. The body's late marker demonstrates that cancellation and
coordinator exit did **not** physically stop it. This is controlled test setup,
not a production recovery procedure.

The test checks Python CLI, YAML CLI, and YAML SDK continuation in separate
runs. It checks the complete task report after exit, read-only source-free
inspection, independent Python and manifest byte changes refused without store
or task mutations, exact predecessor inputs, and once-only markers. Both the
never-started consumer and an unrelated queued root succeed on resume; the
held and failed branches stay blocked where they require success. The test
does not inject any graph, claim, hold, or completion records into the database.

To check [crash durability](#what-a-runner-crash-cannot-lose) on both backends:

```sh
python3 -B tests/installed/ordinary_durable_progress.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_durable_progress.py /absolute/path/to/preview.whl --postgres
```

A one-worker run accepts a root, gates a second body and leaves two
independent ready tasks queued behind it. On SQLite every body first reads its
own committed attempt through an independent read-only connection; on
PostgreSQL the test observes the committed attempt while the gated body waits.
The test then suspends the native coordinator, lets the gated body return into
it and kills it. Before restart, the store and report are unchanged: the root's
receipt is retained, the returned result is not accepted, and the queued tasks
have no attempt. On resume, each queued task is admitted and accepted once.
The gated attempt is held at its original epoch and its consumer is blocked.
