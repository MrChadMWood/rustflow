# Limits, environment and verification

What the local preview supports, which versions were tested, process and resource controls, and how to verify an installed wheel. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Limits and verification

This SQLite path supports [one opt-in retry](retry-details.md) and
[selected rerun of the same source into a linked revision](rerun-details.md).
It does not provide protected execution, general selection or reprocessing,
general continuation, remote workers, general asset publication, partitions,
automation, or catalog support. For the same task subset on a local
PostgreSQL database, see the [Unix-socket preview](postgres-preview.md).
Unsupported declarations such as
`@task(protected=True)` are rejected before run creation or task execution.
The preview makes no non-Linux platform claim.

`tests/installed/ordinary_familiar_tasks.py WHEEL [--postgres]` installs only
the wheel in a fresh venv and runs the familiar task story on SQLite or a
disposable socket-only PostgreSQL 16: integer, `False` and `None` returns, one
classified retry inside the run, a control-only `after` edge, a compaction
task that declares no asset and records no write, an `all_done` join after a
definitive branch failure, and a declared asset task through `flow
materialize`. Each reaches success with that one command; no check,
publication or approval command is involved.

### Tested versions and support direction

The support direction for the initial release is CPython 3.11 or newer and
PostgreSQL 16 or newer, with unmodified dependencies. That direction
is not a list of tested configurations. The installed object journeys were last exercised on one Linux x86-64 host
(glibc 2.43) with CPython 3.14.7 (producers and runners) and CPython 3.13.5 (a
separately provisioned consumer slot from the matching `cp313` wheel), stock
SQLite 3.53.3, the `postgres:16.4` image over a private Unix socket, MinIO
`RELEASE.2024-08-17T01-24-54Z` with bucket versioning, and NumPy 2.5.2,
pandas 3.0.5 and Polars 2.2.0 from the hash-locked scientific requirements.
Workers ran as separate processes and virtual environments on that host, and
in namespace-emulated hosts for the PostgreSQL/S3 lane; no physically separate
hosts, other platforms or other database or interpreter versions were tested.
Each journey prints its own version and isolation line (`MATRIX` for the
separately provisioned worker lanes); the retained evidence for a cut is the
authority for what that cut was tested with.

### Capture the installed environment

Run `rflow environment` or call `rflow.local.environment()` to get the same
version-1 JSON report: interpreter implementation and version, operating-system
and machine architecture names, and the installed preview distribution version.
Save it alongside a run if useful (`rflow environment > environment.json`). Without
`--db`, the command does not open a database, load task source, launch a worker,
or collect hostnames, paths, or environment variables. It describes the current
interpreter, not a historical worker. The report is not an admission or cache key.

Fresh, unconfigured SQLite runs also retain the launch report with the plan.
Read it without source using `rflow environment --db run.sqlite` or
`rflow.local.environment(db="run.sqlite")`. This is the original launch
interpreter's diagnostic identity, not evidence about each task or worker.
No record is created by inspection. A missing report is an error, not a fallback
to current diagnostics. PostgreSQL runs, materialization,
and linked rerun targets do not record this launch report.

Reinstalling the same wheel at a different venv path does not by itself prevent
resume or change the retained report; the native plan still checks the exact
source and execution contract.

### Linux process and resource controls

The native runner starts a fresh isolated Python interpreter for each
attempt, with the runner's environment (unfiltered) and a separate Linux
process group. On exchange exit or failure it attempts to kill processes still
in that group and reap the leader. A process that leaves the group is not covered; abrupt loss of
the runner can bypass cleanup. Cancellation and lease loss fence durable
acceptance but do not prove a process or external effect stopped.

Unconfigured SQLite `run` and `resume` share one renewable attempt path for
scalar and managed object results. Each active worker reserves one separate
SQLite connection for lease renewal. By default it requests a 35-second lease
and renews about every 10 seconds during input staging, child execution
(including Python decoding and encoding), and output installation; a plan's
[execution budgets](#graph-size-and-execution-budgets) change these values. An explicit `deadline_at_ms`,
where supported, still caps the native lease and is not reset by renewal or
resume. Cancellation and renewal contend for the native fence; the supervisor
observes rejection at renewal or the native command rejects the late result.

Each SQLite store connection waits at most five seconds (a renewal connection:
the plan's `exchange_ms` budget) for a lock another connection holds. A
command that still finds the store locked after that wait fails with
`STORE_BUSY` and the limit, instead of a generic native failure; the command
did not complete and can be repeated once the other writer finishes. The
limit itself is unchanged.

The request pipe and the reply from its first byte or EOF each have a
five-second budget and unchanged frame limits. Waiting for the child, including
import and codec hooks, is bounded separately by the task budget (default ten
minutes). Checkpoint deferral attempts use the same budgets. Before any
state is written, the declaration check, including a checkpoint deferral
plan's validation, only parses the source; its child has five seconds plus one
second per 128 KiB of request. The bound only stops a hung checker. A check
that outlives it, for example on a heavily loaded host, fails with
`STATIC_CHECK_DEADLINE` and the bound in milliseconds; the request was not
judged invalid and can be repeated. Set `RUSTFLOW_STATIC_CHECK_MS` in the
environment of `rflow` to a decimal number of milliseconds from 1,000 to
86,400,000 to change the five-second base; the per-size allowance is added
unchanged. An invalid setting is refused with `STATIC_CHECK_LIMIT_INVALID`
before any state is written. Schedule and sensor commands that otherwise
report a declaration mismatch under their own binding code report these two
codes instead. Runner-side input staging and output installation each have the
staging budget (default 30 seconds). Renewal stops by the task budget plus four
staging budgets from claim start (default twelve minutes), even if a staging
syscall is stuck; the runner cannot interrupt an arbitrary blocked filesystem
syscall.

#### Graph size and execution budgets

A plan (unconfigured SQLite or dedicated PostgreSQL, scalar, bytes
or managed objects) accepts up to 100,000 tasks by default. Set
`RUSTFLOW_MAX_PLAN_TASKS` to a decimal count from 1 to 100,000 in the
environment of `rflow` (the native runner inherits it) to change the limit.
100,000 is the hard ceiling of one whole-plan submission transaction. A plan
above the limit is refused before any state is written with
`PLAN_TOO_LARGE: the plan has more than N tasks, the configured limit; ...`;
it is never truncated. An invalid setting is refused with
`PLAN_LIMIT_INVALID`. Each task keeps at most 64 predecessors and the source
at most 8 MiB. Specialized routes (named returns,
checkpoint deferral, once, keyed children, mapped windows, asset selection
and linked repair) keep 64 tasks and 64 KiB of source and refuse a larger
plan with `PLAN_TOO_LARGE_FOR_ROUTE`.

Workers discover ready work in cursor pages of at most 256 candidates. After
an attempt they re-read the same page window, advance the cursor past pages
without ready work, and start the next sweep from the first key only after a
sweep ends. Idle polls read route rows and ready pages, not the whole plan, so
one poll holds at most one page of candidates. Submission, resume
verification and source-free inspection read the whole plan in one
transaction and are linear in tasks plus edges. Each attempt starts a fresh
interpreter that imports the plan's module. A worker writes the module once
and Python compiles it once per worker, so later attempts load the compiled
module and run its top level. Keep slow work out of module scope: it runs in
every attempt.

A plan may declare its budgets once at module scope:

```python
budgets = {"task_ms": 120_000, "exchange_ms": 2_000, "staging_ms": 5_000}
```

All three keys are required integers in milliseconds. Invalid values are
refused before any state is written with `BUDGETS_INVALID`. On the execution
engine, which runs every plan without a
[legacy facet](../../AGENTS.md#where-new-work-goes), budgets apply to every
backend and plan shape (artifact roots, named outputs, deferral, trigger
rules, shared deployments):

| Budget | Bounds | Default | On the execution engine |
| --- | --- | --- | --- |
| `task_ms` | 1,000–86,400,000 | none | Each attempt of every task: past it the worker stops the task process and the attempt **fails** with `failure_class` `timeout`. Other work continues, dependents of the task do not run (an `all_done` join does), the command exits 1, and the timeout is not retried by a `retry` policy |
| `exchange_ms` | 1,000–60,000 | none | The claim lease that the worker of `rflow run`, `rflow resume` or `rflow rerun --parent` requests: seven exchanges, renewed by the worker loop as any lease. A body whose lease could not be renewed by its end is stopped and its attempt goes to its [loss policy](held-task.md) |
| `staging_ms` | 10 to six exchanges | none | No separate bound: input staging and output publication run inside the attempt, under its lease |

`task_ms` is persisted with each invocation and shown as `attempt_timeout_ms`
by `rflow inspect` (and `rflow inspect --attempts`, which also shows each
attempt's `lease_until_ms`), including on a restored store. It is part of the
plan revision: a resume of a source with another `task_ms` is refused with
`ENGINE_RESUME_MISMATCH`, as is a resume of any other edit to the source,
including one that changes only `exchange_ms`. The lease is not part of any
task's spec: it is the setting of the worker that `rflow run`, `rflow resume`
or `rflow rerun --parent` starts, and a shared deployment's `rflow worker`
keeps its own `--lease-ms`. Without
`budgets` an attempt has no timeout and the worker keeps its default lease.

A plan that another facet keeps on the old route has these old-route budgets:

| Budget | Default | Bounds what | When exceeded |
| --- | --- | --- | --- |
| `task_ms` | 600,000 | Waiting for one attempt's task process (import, codec hooks and body) | The process group is killed, the attempt stays **held**, and the command exits 2 naming `TASK_BUDGET_EXCEEDED` |
| `exchange_ms` | 5,000 | One control-store exchange: claim, renewal or one completion transaction | Authority cannot be confirmed: the process is stopped, the attempt stays **held**, and the command exits 2 naming `EXCHANGE_BUDGET_EXCEEDED` |
| `staging_ms` | 30,000 | Each runner-side staging step: input staging, output installation and final artifact verification | The attempt is accepted as **failed** at its object stage (for example `output_write`), and other work continues |

On the old route the claim lease is seven exchanges and renewal is scheduled
every two exchanges, as with the default 35-second lease and 10-second
renewal. A fixed lease or exchange never limits task duration: renewal keeps
a long task alive. Staging is at most six exchanges so that the final,
non-renewed verification fits in one lease after reserving one exchange for
acceptance. Budgets on an old specialized route are refused with
`BUDGETS_UNSUPPORTED`. The plan revision includes the declared budgets, so an
exact resume uses the same values and a changed declaration is a different
plan. Configured budgets are also recorded beside the plan and shown as
`budgets` by `rflow inspect`, including on a restored store; an omitted
declaration uses the defaults and is not shown. Without a declaration, a
renewal that cannot be confirmed keeps the established lost-lease outcome
rather than naming `EXCHANGE_BUDGET_EXCEEDED`. On SQLite, a budget refusal
also prints the run report showing the attempt as held.

Before publishing a result, the runner joins the renewal operation and may
refresh the same fence once to leave time for native acceptance. The final
native artifact verification/sync is **not renewed concurrently**: it has at
most 30 seconds and reserves five seconds of the last acknowledged lease for
the SQL handoff. Slow final verification can still fail despite successful
staging. The native transaction rechecks the fence. If renewal or completion
cannot be confirmed, inspect retained state. For renewable SQLite execution,
the runner can recover a missing completion reply by reading the original
commit and comparing its fence, outcome, and exact result bundle. That result
can unblock dependent tasks without any second acceptance call. An unresolved
dispatch stays held after its last lease expires; the runner does not cancel a possibly newer
attempt, resubmit the completion, or rerun the body based on a missing reply.
An unconfirmed completion with no visible receipt is not proof of rollback.
The SQLite runner does not durably retain a prepared envelope for later
resolution. The supported PostgreSQL routes below retain their original
prepared completion before sending final acceptance.
Explicit `RetryTask` classification remains a separate durable retry decision.
An unconfigured scalar task on SQLite or a scalar task on dedicated PostgreSQL
can explicitly opt into [retry-safe loss recovery](recovery.md#resume-after-runner-loss).
This can permit a new attempt on the original invocation after lease expiry.
A durable prepared PostgreSQL completion without a receipt still holds the
original attempt.

SQLite `materialize` reuses this supervisor for its bounded one-shot graph.
The native materialization claim and atomic required-output acceptance still
govern publication; an accepted prerequisite is resolved from its
exact receipt. This route does not expose materialization retry or resume.
The [dedicated local PostgreSQL routes](postgres-preview.md#renewal-and-lost-replies)
use the same supervisor for scalar returns, raw byte returns, local JSON,
linked execution, configured checkpoints, stock named returns and the
one-shot materialization graph.

There are no per-task CPU, memory, process-count, filesystem, or network quotas
on this route. Process groups and isolated Python imports are not a sandbox;
use trusted code. External isolation or reproducibility controls are optional
and are not prerequisites for execution.

### Verify the installed wheel

From the matching checkout, run the focused acceptance journeys against the
exact wheel under test:

```sh
python3 -B tests/installed/local_preview.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_environment.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_renewal.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_artifact.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_subset_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_subset_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_materialization_dag.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_materialization_dag.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_gated_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_gated_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_scalar_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_scalar_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_scalar_batch_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_scalar_batch_materialization.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_artifact_input_materialization.py /absolute/path/to/preview.whl --faults --postgres
python3 -B tests/installed/ordinary_two_scalar_materialization.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_two_scalar_materialization.py /absolute/path/to/preview.whl --postgres
```

For the PostgreSQL `cli-bytes-root` and `cli-mapping` cases, an unexpected
unknown-outcome exit instead of the expected failure report captures the elapsed
CLI time, fixture marker presence, and a read-only snapshot of the original
database's task epochs, attempt states, and receipt/outbox/reservation flags
before disposable teardown. It logs no credentials, task data, or raw database
errors. The original assertion still fails. A missing receipt or unavailable
snapshot does not establish rollback, and even a present receipt does not make
the missing execution report a pass.

The runner creates its own fresh venv and temporary run directories outside the
checkout. It uses `pip` and the installed CLI and SDK with no source imports or
mocks. The two-worker case makes independent tasks wait for each other's entry
markers, so success requires overlap, not just two worker IDs. The failure case
checks blocked dependents, independent progress, no accepted value or sentinel
leak, rerun refusal, and source-free inspection without repeat effects. A
separate case checks that an unsupported declaration creates neither a database
nor task effects. These checks cover the local preview, not every supported
combination.

The installed SQLite materialization DAG fixture compares a successful batch
with an exception after building the same batch. It checks the failed native
receipt has no bundle, no asset bytes are published, and no success-dependent
task is attempted. A separate case confirms the generator declaration is
refused before execution. A private source fixture separately
verifies worker-owned buffering through native acceptance. The standard
installed interface does not enable generator task declarations.
