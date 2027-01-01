# Local Python DAG preview

The Linux preview runs one static Python DAG through the bundled native engine
using either SQLite or local PostgreSQL. Save this example as `example.py`:

```python
from rflow.local import task

@task
def flag():
    return False

@task
def absent():
    return None

@task
def preflight():
    return True

@task(after=["preflight"], inputs={"flag": "flag", "absent": "absent"})
def join(flag, *, absent):
    if flag is not False or absent is not None:
        raise ValueError("unexpected input")
    return 42
```

```sh
rflow plan example.py
rflow run example.py --db example.sqlite --workers 2
rflow inspect --db example.sqlite
```

For SQLite, use a new database path for `run`. The default is one worker; two
workers can make independent progress. An `inputs` binding passes the named
task's persisted return as a keyword argument. `after` requires the named task
to succeed but does not pass its return: `join` takes `flag` and `absent`, not
`preflight`. All upstream tasks must succeed. If the same upstream appears in
both `inputs` and `after`, it is one prerequisite and still supplies its bound
input. The source declarations can appear in any order. `None`, booleans and
signed 64-bit integers are successful returns; `False` does not mean failure.
By default an ordinary exception or an unsupported return type fails the attempt
and blocks dependent work.

`run`, `resume`, and `inspect` report JSON on stdout with `version: 1` and a
`tasks` object keyed by function name. A task has `status` (`succeeded`, `failed`,
`blocked`, `pending`, `held`, `retry_waiting`, or `cancelled`), a `value` on
success (including JSON `null`), and worker identity where available. A
`cancelled` entry contains only its status. Only `retry_waiting` has
`eligible_at_ms`, a positive signed 64-bit Unix timestamp in milliseconds, and
it has no `value`. `run` and `resume` exit `0` for all-success, `1` for a
reported incomplete run (including a future retry), and `2` for usage or
runtime errors. Runtime errors can occur after execution started; absent or
incomplete output is not proof that no task ran. Inspect the database instead
of assuming a retry is safe. `inspect` exits `0` for a readable report even if
the run did not succeed. It needs neither source nor a running worker and does
not resume tasks.

The SDK accepts paths and returns the decoded report:

```python
from rflow.local import LocalRunIncomplete, inspect, run

try:
    report = run("example.py", "example.sqlite", workers=2)
except LocalRunIncomplete as exc:
    report = exc.report  # CLI-equivalent exit status 1; not a successful run

stored = inspect("example.sqlite")
```

A refused declaration or invalid backend selection raises `ValueError`. A native
command that cannot provide a usable result raises `LocalCommandError`. Neither
case causes an automatic retry.

### Plan admission diagnostics

The SDK checks argument values (`workers`, `max_attempts` and paths) but holds no backend, storage or route combination rules. Before
`run`, `resume`, `resume_linked` or `rerun` launches anything, it sends the exact
request to the native admission table (`flow-local plan check --json`). A refusal
raises `PlanRefused`, a subclass of both `ValueError` and `LocalCommandError`.
Its `diagnostics` list holds the native `{code, task, path, message, hint}`
objects in table order and `codes` their stable codes. The message renders each
diagnostic at the author's source: `Python line N` (the task's first decorator)
or `YAML line L, column C` (the task key), then the code, message, task and hint.
Assert on codes, not message text.

`rflow run|resume|resume-linked|rerun ... --check` prints the same
`{"version":1,"ok":...,"diagnostics":[...]}` report and exits `0` if admitted or
`1` if refused, without running. `rflow limits native` and `rflow.local.limits()`
return the native plan, wire and request limits; the SDK's own bounds are a
generated copy that a flow-cli test keeps equal to that table.

`docs/reference/refusals.tsv` is generated from the native table
(`flow-local plan rules --tsv`): one row per feature-combination refusal, its
phase, and when it is lifted (`lifted_when`: the behaviour the execution engine
must run first, or `semantic:` with the reason it stays).

### The execution engine

`run(...)` and `resume(...)` (CLI `rflow run`, `rflow resume`) send every scalar
DAG without legacy facets to the execution engine; see the [native dispatch
rules](local-preview-native.md#execution-engine-dispatch). Many runs share one
deployment, and each report is the engine run report (`state` per task). `slots`
(CLI `--slots N`) bounds concurrent task bodies, 1 to 64; `workers` is its old
spelling. `max_attempts` is any positive count; a run otherwise follows its
retries to settlement. Without `run_id`, `run` and `submit` continue the one
unfinished run of the same plan revision or start one when there is none,
and `resume` continues it or reports the newest run of the plan; several
unfinished runs raise `ENGINE_RUNS_UNFINISHED`. `new_run=True` (CLI
`--new-run`) on `run` or `submit` always starts a new run. `inspect`,
`cancel` and `cancel_run` address the deployment's only run; with several
candidates they raise `ENGINE_RUN_REQUIRED`, listing recent runs. A plan with a later-stage facet
(artifact root, object store, deferral, hooks, ...) keeps its old
route with one or two workers. Every
trigger rule combines with `inputs`, `retry` and `deadline_at_ms`; follow-up
hooks keep their `after`-only shape. A data input of a join whose rule
tolerates a failed predecessor must be declared `x: T | None = None` (or,
with a [dependency default](../runbooks/local-python-tasks-details.md#declare-an-input-with-a-parameter-default),
`x: T | None = producer.output`) and then receives None. `submit(source, db,
run_id=None, new_run=False)` submits without executing. `runs(db, *, after=None, limit=None, flow=None, state=None, newest=False,
target=None, project=None)` (`rflow runs list`),
`inspect_run(run_id, db)` (`rflow inspect --run-id`), `explain_run(run_id,
task, db, worker=None)` (`rflow explain --run-id R --task T`), `cancel(task,
db, run_id=R)` and `cancel_run(db, run_id=R)` (`rflow cancel --run-id R
[TASK]`) read and control engine runs; each, and `inspect(db)`, also takes
`target=T, project=None` (a project target) in place of `db` or
`postgres=True`. `resume(..., run_id=R, slots=N)`
continues one run. Engine refusals raise `LocalCommandError` whose message
starts with the stable `ENGINE_*` code. YAML authoring still takes joins
without inputs or retry.

## Resume a submitted DAG

The native engine submits the entire DAG atomically before dispatching tasks.
Once submitted, a DAG can be resumed after the runner exits, even if no task
declares a retry policy:

```sh
rflow inspect --db example.sqlite
rflow resume example.py --db example.sqlite --workers 2
```

Use the same backend and database and **exactly the original complete source
bytes**, including comments and line endings. The native engine refuses changed
source or an incomplete retained graph. If initialization was interrupted
before submission committed, an empty store may remain. It cannot be resumed or
adopted; start a new run in a new store instead.

Resume runs queued tasks whose prerequisites succeed, using exact stored values
from accepted predecessors. It does not rerun accepted tasks or reset held,
failed, exhausted, or cancelled tasks. Their dependents still need successful
predecessors; unrelated queued tasks can proceed. Only an already scheduled
[opt-in retry](#opt-in-retry) can repeat an invocation, once it becomes eligible.
Resume is not code repair, task selection, or creation of a new revision.

The SDK equivalent is `resume("example.py", "example.sqlite", workers=2)` from
`rflow.local`, with the same arguments and report handling as `run`.

## Static plan inspection

`rflow plan SOURCE` and `rflow.local.plan(source)` take a source file path
and validate the whole DAG. Neither runs the source or its imports, launches
the native engine, opens a database, nor requires backend configuration. The
CLI writes the plan as JSON; the SDK returns the same JSON-serializable object:

```json
{
  "version": 1,
  "tasks": [
    {"name": "absent", "inputs": {}},
    {"name": "flag", "inputs": {}},
    {"name": "join", "inputs": {"flag": "flag", "absent": "absent"}, "after": ["preflight"]},
    {"name": "preflight", "inputs": {}}
  ]
}
```

Tasks are listed lexically by name, not in execution order. Each declaration
has `name` and `inputs`, with `after` omitted when empty and otherwise sorted
lexically. An opted-in task also has `retry: {"delay_ms": ...}`. The plan
contains no source code or source path and does not report runtime state. Use
`inspect` to see stored outcomes. Do not pass database or worker options to
`plan`. The CLI exits `0` on success or `2` if it cannot read or validate the
source or the command arguments are invalid.

## Opt-in retry

`@task(retry={"delay_ms": 250})` allows one retry after a fixed delay. The
delay must be an integer from 1 through 2592000000 milliseconds (30 days);
`max_retries`, `backoff`, `max_delay_ms` and `jitter` are described in
[Retry failed tasks](../guides/run/retry.md#allow-more-retries-longer-delays-and-jitter). The decorator also
accepts `inputs={...}` and `after=[...]` alongside `retry`. For example, this
read-only task can try again if its input file is not yet present:

```python
from pathlib import Path
from rflow.local import RetryTask, task

@task(retry={"delay_ms": 250})
def count_bytes():
    try:
        return len(Path("input.txt").read_bytes())
    except FileNotFoundError:
        raise RetryTask from None
```

Raising `RetryTask` from an opted-in task is an explicit contract by the author
that repeating that invocation is safe. It does not undo effects or make a
task idempotent. Only the SDK's exact `RetryTask` class classifies the failure:
other exceptions, subclasses, unsupported returns, and module initialization
errors do not schedule retries. The worker does not report exception messages.
Interruption or missing worker results are not retryable classifications; a held
attempt is not replayed. If the retry fails, the task is not retried again.

The database retains retry eligibility after RustFlow exits. The runner does
not sleep waiting for a future retry. Save the example as `retry.py` and run:

```sh
rflow run retry.py --db retry.sqlite
```

If `input.txt` was absent, inspect the report and use `resume` at or after
`eligible_at_ms` (after placing the input file):

```sh
rflow inspect --db retry.sqlite
rflow resume retry.py --db retry.sqlite --workers 2
```

A resume before eligibility does not dispatch the waiting task, but can still
run unrelated queued tasks whose prerequisites succeed.

## Cancel a named task

Select an existing preview run and one exact task name (an ASCII identifier
of at most 64 characters). Cancellation needs neither the Python source nor
a worker and does not initialize a new store.

```sh
rflow cancel count_bytes --db retry.sqlite
rflow inspect --db retry.sqlite
```

The SDK equivalent is `cancel("count_bytes", "retry.sqlite")` from
`rflow.local`. A successful command acknowledges the native decision as
JSON, which the SDK returns as a dictionary, for example:

```json
{"version":1,"task":"count_bytes","disposition":"cancelled_before_dispatch"}
```

- `cancelled_before_dispatch`: the task no longer dispatches and reports
  `cancelled`. This includes cancelling a scheduled retry, so it does not mean
  no earlier attempt ran.
- `held`: the attempt is held because it may have started. If cancellation
  wins against completion, a late return cannot become the accepted result.
- `already_accepted`: completion won; the accepted result is unchanged.

Tasks that depend on a cancelled or held task cannot proceed; independent
work can continue. Cancellation does not physically stop a task body or its
subprocesses, undo effects, release a hold, or authorize repeat.
`rflow cancel --run` (SDK `cancel_run`) records one durable run-wide intent and
applies the same per-task decision to every task; see
[the runbook](../runbooks/cancel-details.md#cancel-the-whole-run). If the command fails or its
acknowledgement is unusable, inspect the stored report rather than assuming
the request did not commit. The SDK raises `LocalCommandError` in that case
and does not automatically retry.

## Local PostgreSQL 16

Start PostgreSQL 16 on the same Linux host and precreate a fresh, dedicated
database for this one run. Use a trusted local server, socket directory, role,
and database; the role must be able to create RustFlow's tables in that database.
`run` does not create the database itself. It refuses a database with an existing
run and does not adopt, replace, or resume that run. Use `inspect` to read the
existing report, `resume` to continue an existing submitted DAG, or precreate
another dedicated database for a new run.

Supply `RUSTFLOW_POSTGRES_DSN` in the trusted process environment. The native
engine checks that the connection uses a single local Unix socket, specified by
an absolute socket directory. TCP is not supported, including loopback. For
example, with a local role that does not require a password:

```sh
export RUSTFLOW_POSTGRES_DSN='host=/run/postgresql dbname=rustflow_preview user=flow_preview'
rflow run example.py --postgres --workers 2
rflow inspect --postgres
```

`--postgres` takes no value. On `run`, `resume`, `inspect`, and `cancel`, choose
exactly one of `--db PATH` and `--postgres`. Do not pass the DSN as a command
argument, put it in source, or print it in logs; connection failures are
reported without the DSN. If your DSN contains a credential, provide it through
a trusted environment setup, not by typing it into shell history.

In the SDK, use `run("example.py", workers=2, postgres=True)`,
`resume("example.py", workers=2, postgres=True)`, `inspect(postgres=True)`,
and `cancel("flag", postgres=True)` without `db`. Setting the environment
variable does not select PostgreSQL. Planning, task values, report format, and
exit semantics are the same as for SQLite. Two workers use separate database
sessions; inspection needs the database server, but not the source or an
active RustFlow process.

For unconfigured tasks with `output_codec="json"` (built-in v1), use
`rflow run dag.py --postgres --artifact-root /absolute/private/cas` with a
dedicated database and existing private directory. To continue pending work,
use `rflow resume dag.py --postgres --artifact-root /absolute/private/cas` with
the original database, exact source and CAS. The SDK accepts the same root as
`artifact_root=`. This route does not repeat uncertain work. Classified
retries, cutoffs, `--max-attempts 1` and linked rerun (including retries
inside the linked target) are described in the
[PostgreSQL preview](../runbooks/postgres-preview.md) and
[rerun](../runbooks/rerun-details.md) runbooks. Missing or corrupt retained bytes needed by pending consumers
prevent continuation. `rflow inspect --postgres` still reads the retained
report without source or CAS access.

## Static source rules

- A project flow, and any file run on the execution engine (`run`,
  `resume` and `rerun` with `--slots` or `--run-id`, and deployment
  submission), may import installed packages at module scope, like any
  Python module: `import pandas` or `from sales_helpers import clean` at the
  top of the file. Module scope may also hold other code: constants,
  classes, helpers with other decorators and wildcard imports. The planner
  reads the file without importing or running it, so these imports run
  only in each task attempt, and a package the planner's Python lacks does
  not stop `project plan` or `apply`. Tasks stay module-level `@task`
  functions with literal arguments, and module-level code cannot rebind
  `task` or a task name. Each attempt imports the flow's stored copy (the
  file's text kept by the plan) as a module in a fresh interpreter, so its
  top level runs in every attempt, and a module beside the flow file is
  not importable: only that one file is stored. Install helper code or put
  it on `PYTHONPATH` for the worker; see
  [Lay out the directory](../guides/automate/projects.md#lay-out-the-directory).
  Relative imports stay refused for the same reason.
- The input is a regular UTF-8 file of at most 8 MiB for an ordinary plan
  (specialized routes such as named returns, once,
  mapped windows and linked repair keep 64 KiB and 64 tasks,
  refused natively with `PLAN_TOO_LARGE_FOR_ROUTE`). The planner validates
  syntax, declarations, bindings and the whole graph without importing source,
  executing it, or opening the database. The worker receives the exact decoded
  source text, including original line endings, not a path to reopen.
- Nesting depth is bounded only by the Python that plans or runs the task:
  the planner and the engine worker compile the module's text and walk its
  syntax tree with explicit stacks, so a body such as `return a0 + a1 + ... +
  a999` or a long `if`/`elif` chain plans and runs wherever that Python
  compiles it. CPython's own limits differ by version: in a function body,
  3.11 accepts about 2,900 chained operators or `elif` branches, and 3.12 and
  later about 5,900 `elif` branches and 9,900 chained operators (3.14 about
  28,000). Past that, `rflow plan` refuses the file with `line N: task NAME
  nests too deeply for Python 3.X's compiler (...)`, naming the first
  top-level statement that fails, and an attempt on a worker whose Python
  cannot compile the module fails with `task NAME cannot start: Python
  cannot compile module M: ...`. Parentheses nest at most 200 deep (`too
  many nested parentheses for Python's compiler`). Split a long chain, for
  example `sum([a0, a1, ...])`.
- On the execution engine the plan names the file's module (its file name,
  or `flow_plan` when the name is not a usable module name). The stored plan
  retains the module's
  source text and that module name (the file name without its directory),
  but never the local path or directory of the source, task output, or
  exception text other than the redacted attempt failure message.
- The other routes (a file run without `--slots` or `--run-id`) are
  stricter. Module scope there allows one leading docstring, absolute
  imports rooted in the standard library, unaliased imports of `task` and
  `RetryTask` from `rflow.local`, synchronous function definitions, the
  literal `infer_inputs` Boolean and one literal `budgets` dictionary (see
  [execution budgets](../runbooks/local-limits.md#graph-size-and-execution-budgets)).
  No relative or wildcard imports, other module assignments, classes,
  dynamic declarations, duplicate bindings, or aliasing those SDK imports;
  such a plan is refused with `MODULE_CODE_UNSUPPORTED_HERE`. Imports
  execute in the worker, not the planner. The planner does not test that a
  standard library import is available.
- Use `@task` or `@task(...)` on module-level functions, after the `task`
  import. The only supported keyword arguments are `inputs`, `after`, and
  `retry`, with no unpacking. `inputs` is a literal dictionary of parameter
  names to upstream task names. Each task parameter has exactly one binding.
  `after` is a literal list of unique ASCII task names and may be empty.
  The combined graph rejects unknown tasks, self-dependencies, and cycles.
  `retry` is a literal dictionary. Tasks cannot have positional-only or variadic
  parameters or be generators. Module-level functions (including undecorated
  helpers) cannot have type parameters. Defaults are passive literals or, on a
  task parameter, a dependency default `producer.output` or
  `producer.named_output("slot")` naming a task defined above it. Annotations
  are refused except a passive type expression on a dependency-default
  parameter or a task's return, and the optional-input form `x: T | None =
  None`. Nested decorators are unsupported. Use `inputs`, a dependency default
  or `after`, not direct calls, to depend on another task.
- Source declares 1 to the configured plan limit of tasks (default 100,000;
  `RUSTFLOW_MAX_PLAN_TASKS` sets 1–100,000) and at most 64 bindings per task.
  A larger plan is refused with `PLAN_TOO_LARGE` before any state is written;
  it is never truncated. Module bindings and function parameters use ASCII
  identifiers of at most 64 characters. Host/native JSON frames are at most
  64 MiB.

## Trust and exclusions

Run only **trusted source in a trusted installation and working directory**.
Static planning is not a sandbox. A function body executes with the invoking
user's permissions and can use the filesystem, network, or start subprocesses.
Use a trusted directory for the database as well. Task stdout and stderr are
discarded, including inherited stdout and stderr in subprocesses. Task exception
details are not returned. An interrupted worker or missing result is not an
ordinary failure and does not establish that external effects stopped. Do not
place secrets in source, its file name or returned values: an execution-engine
plan stores the source and its module name.

SQLite supports an explicit [same-source selected rerun](../runbooks/rerun-details.md)
into a fresh database. The native runner checks the complete original plan in
one read snapshot, then atomically records the selected graph and its link in
the new database. The linked revision and task input pins bind the exact parent
and omitted predecessor receipts; a control-only receipt is not a worker input.
For a selected producer with a prior accepted artifact, the linked revision
also binds that historical receipt and reference separately from reused inputs.
The `recomputed` report field describes the planned repeat, not a new acceptance.
Optional downstream closure of the named tasks and then missing-upstream
completion are resolved in the same snapshot. Equivalent effective selections
with identical retained evidence have the same revision regardless of flag use.
The worker request itself is still the v1 task and scalar argument envelope.
For an explicit single-task repair, the rerun command also accepts a bounded
`repair_source` string alongside the original plan, and a named `--repair-task`
seed. Before target creation, the isolated Python preflight verifies that only
that function body changed. The original plan digest does not include the repair
field; the linked target revision separately binds the repaired task and raw
source digest. The worker receives the repaired source only for that task.
`resume-linked` takes the same original plan and, when pinned, the exact repair
source. It validates the selected graph and retained receipts in the target,
then uses the ordinary native claim path. It does not read the parent store or
submit invocations.

This preview excludes protected operations, arbitrary exception retry, additional
retry controls (jitter, backoff, deadlines), general code repair, implicit selection
expansion, and general reprocessing. It does not support tolerant joins,
other trigger rules, or dynamic expansion. It also excludes task groups, assets
and artifact publication, partitions, checks, scheduling and automation, cross-host
PostgreSQL, TLS, remote workers, and non-Linux operation. It is not the full r3.2
Python API.
