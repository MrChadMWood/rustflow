# Linux local preview: native runner protocol (v1)

`flow-local` is the ordinary-only companion executable used by the local Python
preview. It is not the legacy `rflow` executable. Use the installed Python
preview to validate Python declarations and invoke the companion; the native
boundary validates the submitted graph, not Python source syntax.

Ordinary scalar plans run on the execution engine: many runs share one
deployment, the report carries `state` per task, and retries settle inside the
run. See [Execution engine dispatch](#execution-engine-dispatch) for those
commands and replies. The sections from Run through Inspect and report
describe the old, frozen route that a plan with a later-stage facet (artifact
root, object store, deferral, hooks, ...) still takes: fresh store,
fixed run, one or two workers and the `status` report.

## Run

```text
flow-local run (--db PATH | --postgres) --python ABSOLUTE_PATH --workers N [--run NAME] [--max-attempts N]
```

Send one UTF-8 JSON object on stdin, terminated by EOF:

```json
{"version":1,"source":"...","tasks":[{"name":"extract","inputs":{}},{"name":"prepare","inputs":{}},{"name":"join","inputs":{"value":"extract"},"after":["prepare"],"retry":{"delay_ms":1000}}]}
```

The input is limited to 512 KiB, including at most 64 KiB of decoded UTF-8 source.
Use 1–64 uniquely named tasks and at most 64 input bindings per task. Names and
parameters match `[A-Za-z_][A-Za-z0-9_]{0,63}`. An input maps a keyword parameter
to a required upstream task; multiple parameters may point to the same task.
Optional `after` lists up to 64 distinct upstream task names that must succeed
without supplying a keyword argument. Omit it or use `[]` for no control edges.
A task named in both `after` and `inputs` is one required predecessor and
supplies only the explicitly bound input parameters.
Omit `retry` for no retry. When present, it must be an object with only
`delay_ms`, an integer in `1..=60000`. It enables at most one retry for a
classified failure, not for an ordinary failure or an ambiguous exchange.
Unknown or duplicate fields, missing predecessors, self-dependencies, and
cycles across either edge kind are refused before opening a database connection
or launching Python.

Select exactly one database backend. With `--db`, each run requires a fresh
SQLite filename in a trusted local directory. With `--postgres`, each run
requires a dedicated, precreated PostgreSQL database (tested with PostgreSQL
16). RustFlow does not create or drop databases. It initializes its schema
once with the reserved preview namespace and a fresh deployment incarnation;
it refuses an existing RustFlow schema without modifying it.

Both backends submit the entire validated graph in one transaction, pinning the
exact code and normalized graph digest, keyword bindings digest, inline scalar
result contract, and optional retry policy on native invocations. Schema
initialization is separate: interruption before the plan commits can leave an
initialized but empty store. That store cannot be resumed or adopted by `run`;
use a fresh SQLite path or dedicated fresh PostgreSQL database. The worker pool
starts only after submission is acknowledged. Both backends use the same
required-success predecessor union for native readiness and admission. Each
worker claims through its own connection bound to the run's deployment identity;
a child starts only after an acknowledged native claim and verification of the
exact successful receipt for each predecessor in that claim. The runner reads
result bundles to construct arguments only for `inputs`, not for control-only
predecessors. It does not use an in-memory results cache or a latest-value query.

### PostgreSQL endpoint

Set `RUSTFLOW_POSTGRES_DSN` in the runner's environment, not on the command line.
For example, with local peer authentication:

```text
host=/run/postgresql port=5432 dbname=rustflow_preview user=local_role
```

Provide exactly one absolute Unix-socket directory and explicit `dbname` and
`user`. A single port may select a different local socket name; the default
is 5432. An explicit password is optional, according to local server policy.
Only these connection/authentication fields are used; caller-supplied startup
`options` and TLS requirements are refused. There is no TCP, `hostaddr`, host
list, implicit/default host, libpq environment or service fallback. Connect
and authenticate within five seconds per session attempt, with no retries.
Use a trusted local socket directory and server. Native errors do not print
the DSN or driver diagnostics, and the DSN is not stored in the preview
database or report. The Python child inherits the runner's environment
unchanged, including the DSN when it is set; RustFlow does not filter it.

The trusted interpreter runs `rflow._local_worker` as an ordinary Python
process with the runner's environment unchanged, which Python honours
(`PYTHONPATH`, other `PYTHON*` variables, the user site). The worker module
comes from the `rflow` installed in the interpreter's site-packages; the
current directory is not put on the import path. Preserve the actual interpreter path (e.g. a virtual environment
symlink); the worker module must be installed in that environment. The child
gets one EOF-delimited object on its private stdin pipe (at most 512 KiB):

```json
{"version":1,"source":"...","task":"join","inputs":{"value":false}}
```

Its private stdout pipe returns one EOF-delimited object (at most 1 KiB) and the
child must exit zero. Exact replies are `{"version":1,"status":"succeeded","value":null}`,
`{"version":1,"status":"failed"}`, and `{"version":1,"status":"retryable"}`. A successful
value can be null, boolean, or a signed 64-bit integer, including `false`, `true`,
and zero. Only the worker's explicit `RetryTask` classification produces a
`retryable` reply; neither failure reply carries a value or error text. Body stdout and
stderr are suppressed by the worker, and native diagnostics do not print child
output, source, arguments, paths, or exceptions. The JSON report intentionally
contains accepted scalar results; do not return secrets as results.

The runner bounds both pipe directions and attempts process-group cleanup when
the exchange ends. Unconfigured ordinary SQLite scalar and managed-object
execution renews the native lease independently of the exchange, subject to the
retained cutoff where supported. See the [runner limits and scope](../runbooks/local-limits.md#linux-process-and-resource-controls).
A missing, oversized, malformed, timed-out, or otherwise unusable reply is not a confirmed
task failure: the claim is held, not executed again. An interrupted runner may
leave an unresolved dispatch which is treated as held after lease expiry; a hold
is not proof that the process or external effects stopped. Native acceptance
fences late results. A valid `failed` response yields an accepted failure; its
dependents are blocked and unrelated work can still run.

## Resume the exact retained run

```text
flow-local resume (--db PATH | --postgres) --python ABSOLUTE_PATH --workers N [--run NAME] [--max-attempts N]
```

Use the existing database and supply the same plan as for `run`. No retry policy
is required. Before registering a worker or dispatching anything, the runner
opens the existing deployment read-only and checks the full task count and every
invocation, dependency, and optional retry policy. Exact source bytes must match;
JSON object field order, task array order, and `after` list order do not affect
identity. Adding or removing a control edge changes plan identity even if that
producer is already required by an input binding. A mismatch or incomplete
submission is refused; `resume` does not submit or alter the plan. After an exact
match, native readiness can dispatch pending tasks using the same accepted
predecessor results. Accepted successes and final failures remain unchanged;
held and cancelled work is not repeated. Expired claims are recovered as holds
under the existing fences, not made runnable. Required-success dependents stay
blocked while unrelated pending work can continue.

For PostgreSQL managed JSON v1, use `--artifact-root ABSOLUTE_PATH` with
the original artifact-enabled plan. One active, read-only PostgreSQL snapshot
checks the canonical tagged local-CAS descriptor, its digest, and the full
invocation and predecessor pins. Before starting workers, the runner checks
accepted object bytes needed by pending consumers. At dispatch it checks the
claimed predecessor receipts and verifies the bytes again before decoding.
This is not a restore or repair operation; it cannot adopt a shared plan, stage
an unverified file, or grant a second attempt. A plan started with
`--object-store FILE` instead records the tagged configured-S3 descriptor;
resume then requires `--object-store` (not `--artifact-root`) and verifies the
exact bucket version, length and digest of each needed input.

A valid `retryable` reply schedules one durable retry if the task's policy allows
it. Without a policy, or after the retry was used, it becomes an ordinary final
failure. The retry runs under a fresh fenced attempt, with the same pinned
predecessor results. The worker engine continues ready tasks but does not stay
alive solely for a future retry:
`run` or `resume` then exits 1 with `retry_waiting`. Resume again at or after
eligibility. If other work keeps the runner alive until the retry becomes due,
the existing workers can claim the retry without an explicit restart.

## Cancel one task

```text
flow-local cancel TASK (--db PATH | --postgres)
```

Select the existing ordinary preview database and an exact, case-sensitive
task name matching `[A-Za-z_][A-Za-z0-9_]{0,63}`. This command does not read
stdin, load Python source, launch a worker, or create a database. It uses the
existing writable SQLite store or the same PostgreSQL Unix-socket rules as run.

On exit 0, stdout contains one JSON object, for example
`{"version":1,"task":"join","disposition":"cancelled_before_dispatch"}`.
The native disposition applies to the named task only:

- `cancelled_before_dispatch`: the task never acquired a dispatch and will
  not run.
- `held`: the task has dispatch history and will not dispatch again, including
  when its next retry was scheduled but unclaimed. A late worker reply cannot
  publish a result or replace the hold; the running peer may exit 2 when its
  late publication is refused. This is not a physical stop or evidence that
  the body or external effects stopped.
- `already_accepted`: a native result (success or failure) won arbitration;
  the existing receipt and value, if any, are unchanged.

Missing tasks, non-preview or ambiguous stores, and already-released exclusion
do not produce a success acknowledgement and exit 2. A storage or output
failure can leave the cancellation outcome unknown. Inspect the retained state;
an error or missing acknowledgement is not evidence that nothing committed.
Cancellation does not release a hold or authorize another attempt. Unrelated
tasks remain eligible to proceed under native readiness rules.

## Inspect and report

```text
flow-local inspect (--db PATH | --postgres)
```

Inspection works with no workers, source, or interpreter. It opens the native
SQLite WAL database read-only (SQLite may use its normal WAL/SHM coordination
files) or connects to PostgreSQL with a read-only session and verifies the
preview deployment identity. Run, resume, and inspect report
`{"version":1,"tasks":{...}}` on stdout. Each task
has `status`: `succeeded`, `failed`, `blocked`, `pending`, `retry_waiting`,
`cancelled`, or `held`. A `cancelled` entry has no other fields.
`eligible_at_ms` is the persisted Unix epoch millisecond timestamp for
`retry_waiting`. A scheduled retry retains that status until claimed, even if
its timestamp has passed; it has no current execution receipt or worker.
`value` is present only on success (including explicit `null`). `worker` is the
native worker incarnation from an accepted execution receipt, not an assigned
slot or a synthetic identity for unclaimed work. A claimed task still within its
lease is `pending` until a receipt or hold is visible. `blocked` is a read
projection of a queued task whose required data or control predecessor failed,
is held, was cancelled, or is itself blocked; no fictitious attempt or failed
receipt is written for it.

Run and resume exit 0 if all tasks succeeded, 1 for a completed report with non-success
outcomes, and 2 for usage, validation, or runtime errors. A runtime-error exit
can still emit a native snapshot if one is available. Inspect exits 0 on a
readable report regardless of task outcomes, 2 if it cannot read or report.

## Plan admission

One native table decides plan admission. Each row has a stable code, a phase
(`request`, `wire`, `mapping`, `window` or `admission`), a message, a hint and
when it is lifted (`lifted_when`: the behaviour the engine must run first,
`semantic:` with the reason it stays, or `already on the execution engine` for
a row that no longer refuses an engine plan); `flow-local plan rules --tsv` prints it as
`docs/reference/refusals.tsv`. Run and resume evaluate the wire, mapping, window
and admission rows at their former places, in table order, so the first refusal
keeps its former exit. A plan refusal that used the single contract message now
reports its codes: `CODE: message (task T)`, plus `(+N more; see flow-local plan
check --json)`.

`flow-local plan check --json [--yaml] [--config] COMMAND ARGS...` reads the plan
frame on standard input and evaluates every row, including the request rows the
SDK applies before launch, for `run`, `resume`, `resume-linked`, `rerun` or
`rerun-postgres` arguments. It never refuses a flag combination as usage: it
writes `{"version":1,"ok":BOOL,"diagnostics":[{code,task?,path,message,hint}]}`
and exits `0` if admitted, `1` if refused (`PLAN_MALFORMED` for an unreadable
frame), `2` for unusable arguments. `flow-local limits native --json` writes the static
plan, wire and request limits and the effective `max_plan_tasks`.

## Execution engine dispatch

`flow-local` sends every ordinary scalar DAG to the execution engine
(`flow-engine` over the v2 SQLite or PostgreSQL store) unless the plan has a
facet the engine does not run yet. `flow-local plan route --json`
reads a plan frame and writes `{"version":1,"route":"engine"|"legacy",
"facets":[{"name","stage"}],"executor_linked":BOOL}`; each facet (artifact
root, object store, managed objects, named outputs, once, loss policy, assets, resources,
follow-up hooks, keyed children, plan size above the engine's task limit, ...)
once named, in `stage`, the step that moved it to the engine; none remain, so `facets` is
empty. Keyed children are an engine expansion (store format 231, the
`expansion` table). A monthly window plan (bound only by `rflow mapped run-window` and
`resume-window`) is an old command form rather than a facet: `run` hands it
to the old route, `plan route` reports `legacy` with no facet, and every
other engine command refuses it with `ENGINE_ROUTE_UNAVAILABLE`. A plan with any facet behaves exactly as before on its old,
frozen route, which still runs one or two workers with at most one attempt per
stop; `--slots` above 2, `--run` and `--max-attempts` above 1 refuse such a
plan with `ENGINE_ROUTE_UNAVAILABLE`, listing its facets.

The worker loop (`flow_runtime::exec`) is linked into the build
(`executor_linked: true`). Plain `run` and `resume` reach the engine;
`--slots N` (concurrent task bodies, 0 to 64) and `--workers N` (its old
spelling) are equivalent. `--slots 0` submits without executing; a positive
count executes the run in this process: one worker with that many slots
claims, runs each task as one Python child of `rflow._engine_worker` (with
the worker's environment unchanged),
renews leases, and returns when the run is settled, including any retry delay.
`--max-attempts N` stops the worker after N attempts and leaves the run
resumable. An unusable child reply is a final `child_protocol` failure; it is
never retried. A lost attempt (an expired lease) is held under the default
loss policy `Hold`; there is no release command yet.

On the engine, the fixed run name and fresh-database requirement are gone:
many runs share one deployment (SQLite `--db PATH`, created on first submit;
PostgreSQL schema `flow_native_v2` in the `RUSTFLOW_POSTGRES_DSN` database).
`run` submits (the same `--run` name and plan replay the submission), then
executes and follows it. Without `--run`, `run` continues the one unfinished
run of the plan revision, or, when there is none, admits a new run under the
key `run-<first 16 hex digits of the revision digest>-<n>` (the smallest `n`
not yet used), which concurrent plain runs of the same state also choose, so
one admission wins and the others replay it. A run is unfinished unless its
cancellation was requested or it is sealed with every task settled (no
`waiting`, `ready`, `running`, `deferred`, `retry_wait` or `held` task).
Several unfinished runs refuse with `ENGINE_RUNS_UNFINISHED`, which names
them, before anything is written. `run --new-run` admits a new run under a
generated name; it cannot be combined with `--run`. `resume --run NAME`
requires the same plan revision (`ENGINE_RESUME_MISMATCH`) and continues the
run; nothing succeeded reruns. Without `--run`, `resume` continues the one
unfinished run of that revision, reports the newest run of that revision when
none is unfinished, and refuses with `ENGINE_RUNS_UNFINISHED` when several
are; it never admits a run. With `--control-stdin` the plan frame is the
first line of standard input and the caller holds the rest of it open (the
SDK's `rflow run` and `rflow resume` do): when it ends, the caller is gone,
and the worker loop stops its bodies and returns, leaving their attempts to
the loss policy. When `run` continued an existing run, or found
nothing it could move, it writes one advisory line to stderr after the report
(`rflow: continued unfinished run RUN (now STATE)` or `rflow:
nothing to do: run RUN is STATE`); the report itself is the `inspect` report.
`inspect`, `cancel TASK` and `cancel-run` (the old command forms) address the
deployment's only run. When several runs could match, they refuse with
`ENGINE_RUN_REQUIRED`, which lists the newest runs first; name one with `--run`
(`rflow runs list` lists them). `--max-attempts N` (any positive
count) stops dispatching after N attempts. The five join trigger rules
(`all_success`, `all_done`, `one_success`, `none_failed`,
`none_failed_min_one_success`) combine with data inputs, `after`, the retry
policy and `deadline_at_ms`. The hooks `on_success` and `on_failure` are
engine trigger rules too (store format 229 adds them to the `trigger_rule`
vocabulary): a hook waits until every predecessor is decided, then is ready
when all succeeded (`on_success`) or any failed or was `upstream_failed`
(`on_failure`), and otherwise `skipped`. A data input from a predecessor that a tolerant
trigger rule lets fail must be declared optional (`optional_inputs` in the
frame; `x: T | None = None` in Python) and then receives None; otherwise
`REQUIRED_INPUT_FROM_TOLERATED_FAILURE` refuses the plan.
Retry maps to the engine's retry policy with the retryable failure class
(`RetryTask`). A store of another format (for example one written by an
`--artifact-root` run) refuses with `ENGINE_STORE_FORMAT` and is left
unchanged: stores are never converted.

The run report's `state` is `active` or `cancelling` while work can still
start, `blocked` when only a hold keeps it open, and once settled `cancelled`
(a run cancellation cancelled at least one task), `failed` or `succeeded`: a
run cancellation that reached only settled tasks leaves the outcome alone. A
failed hook is not its run's failure: the run's state (in the report,
`rflow runs list`, retention, automation's finished-run triggers and the
history manifest) and the command's exit status leave it out, and a skipped
hook does not make the exit status 1. `counts` still counts it.
`inspect-attempts` (`rflow inspect --attempts`) with only `--db PATH`,
`--postgres` or a profile serves the attempt history of the deployment's only run through
the shared reader (`rustflow.engine-inspect/1`, as `__engine_read inspect`);
with several runs it refuses with `ENGINE_RUN_REQUIRED`. Old-route commands do
not address an engine deployment: any other command naming an engine SQLite
file (`--db`, `--from-db`), and the
`recovery-status|validate|activate|deactivate` verbs on a PostgreSQL database
that holds engine runs and no old schema, refuse with
`ENGINE_ROUTE_UNAVAILABLE` before reading or writing it. Engine runs have
their own forms: `rerun --parent RUN`, `restore` and `recovery`.

The engine path evaluates only the wire rows of the admission table; rows
lifted on the engine (`already on the execution engine`: trigger rule, retry and deadline scope
pins among them) still guard the old facet routes (`flow-local plan rules
--tsv --all`). Engine verbs, all with `--db PATH` or `--postgres`; `runs
list`, `inspect`, `inspect-attempts`, `inspect-materialization`, `explain`,
`cancel` and `cancel-run` also take `--profile FILE` or `--backend NAME`
(what `rflow ... --target T` resolves to) in their place, as does the
shared reader `__engine_read` (`export-workspace`, `history`, `openlineage`,
`lineage-emit`, `inspect`), and naming the deployment twice is a usage error:

| Command | Reply |
| --- | --- |
| `run|resume ... --slots N [--run NAME]` (or `--workers N`) | run report: `{version, route:"engine", run, revision, created_at_ms, task_count, sealed, cancel_requested, state, counts, tasks:{T:{state, attempts, retries_used, trigger_rule, failure?, failure_class?, failure_message?, cancel_requested?, attempt_timeout_ms?, eligible_at_ms?, value?}}, keyed_children?:{PRODUCER:{template, sealed_at_ms, children:{KEY:TASK}}}}` (`keyed_children` is present once a keyed producer has succeeded and its children, `TEMPLATE:` and 32 hex digits of the key's SHA-256, are tasks of the run; `task_count` counts them; `attempt_timeout_ms` is the plan's `budgets.task_ms`, each attempt's timeout; a timed-out attempt fails with `failure_class` `timeout`; `eligible_at_ms` is the persisted time a `retry_wait` task, or a `deferred` checkpoint task at its wake, becomes claimable; checkpoint bytes are never reported; `failure_message` is the current attempt's bounded, redacted failure message, as in [attempt lifecycle](attempt-lifecycle.md)); exit 1 when executed and not all succeeded (a failed or skipped hook excepted) |
| `runs list [--flow NAME] [--state STATE] [--newest] [--after RUN] [--limit N]` | `{version, route, runs:[{run, revision, created_at_ms, task_count, sealed, cancel_requested, flow, context, state}], next}` in run-key order, or with `--newest` by `created_at_ms` then run key, both descending; at most 256 per page. `next` is the last run when the page is full; with `--newest`, an `--after` run that no longer exists (not even as a tombstone) is refused with `ENGINE_RUN_NOT_FOUND` |
| `inspect [--run NAME]` | the run report; exit 0 |
| `cancel-run [--run NAME]` | the run cancel reply below with `tasks:{T: outcome}`; exit 0 |
| `explain --run NAME --task T [--worker W]` | `{version, route, run, revision, task, state, trigger_rule, predecessors, guards, decisive, gate?, hazard?}`: the claim guards' verdicts in guard order and the decisive one (the first that does not admit; `null` when every guard admits); without `--worker` the guards of a worker (1, and 5 and 6 when they would refuse an unregistered worker) are `not_evaluated`, so `decisive` is what holds the task for every worker. `gate` is guard 9's evaluated gate tree for a gated or ordered task; `hazard` (`{code, message}`) names a run held by its flow's active-run limit while a run of the flow waits on an order or a gate. `partitions` is `null` for a task without partitions, else `{outputs:[PORT], inputs:[PORT+parameter]}` with each `PORT` `{asset, domain, mapping, reported, count, states:{STATE: N}, slices:[{key, state}], more}` at the run's pinned revisions: the first 16 slices in key order, `more` when there are others |
| `cancel [--run NAME] [TASK]` | `{version, route, run, found, task?, outcome, tasks?}`; exit 1 when the run or task is unknown |
| `recovery list [--after RUN/TASK/EPOCH] [--limit N]` | `{version, route, holds:[{run, task, epoch, reason, commit, opened_at_ms, state}], next}`: open holds in key order |
| `recovery inspect --run NAME --task T [--epoch N]` | `{version, route, found, hold, invocation:{state, epoch, once, cancel_requested}, decides_invocation, reservations, overlapping_reservations, once_admissions, resolutions}`; the latest hold without `--epoch`; exit 1 when there is none |
| `recovery resolve --run NAME --task T --epoch N --action A --actor NAME --explanation TEXT [--evidence DIGEST] [--risk TEXT] [--value JSON | --result PATH]` | `{version, route, replayed, resolution, after}`; `after` is the `inspect` reply once the action is recorded. `--value` reconciles a task with one default-codec `return` slot from a plain JSON value; the commit is derived from the held fence and the value |
| `rerun --parent RUN (--run NAME \| --dry-run) --from T [--from T ...] [--downstream] [--upstream] --python ABS [--slots N] < plan frame` | `{version, route, dry_run, decision:{parent, parent_revision, tasks:[{task, action, reason, source_run?, commit?}], counts:{run, bind, skip}}, replayed?, report?}`; `report` is the new run's report; exit 1 when executed and a re-executed task did not succeed; a refusal is `ENGINE_RERUN_REFUSED` with the diagnostic codes. With `--profile FILE` or `--backend NAME` in place of `--db`/`--postgres` it only submits (`--slots 0`; another slot count is a usage error): the profile's worker drives the run |
| `restore status` | `{version, route, namespace, incarnation, active}` |
| `restore deactivate --expect-incarnation ID` | the status after deactivation |
| `restore copy --db SOURCE --target-db NEW --expect-incarnation ID` | the status of the inactive copy (SQLite only) |
| `restore validate --expect-incarnation ID` | `{version, route, namespace, incarnation, active, runs, invocations, bindings, open_holds, expired, cutoffs:[{run, task}], problems, recovered:[]}`; `expired` counts the accepted outputs whose value retention let go, kept expired with their records and not a problem; exit 1 when a problem or cutoff would refuse activation |
| `restore activate --expect-incarnation ID` | the validation reply under the new incarnation with `recovered:[{run, task, recovery}]`; a refusal is `ENGINE_RESTORE_REFUSED`, a wrong expectation `ENGINE_RESTORE_INCARNATION` |

`rerun --parent` is a linked run (`rflow rerun SOURCE --parent RUN --run-id NEW --from T`):
the seeds and their closures re-execute, every other task whose declaration is unchanged
and whose parent outcome is a retained, intact success is bound to that exact receipt
(`action: bind`, no attempt; the report shows its value), and the rest is `skipped` with
failure `not_selected`. A task whose declaration changed re-executes with all its
dependants. Before planning, the wire declarations are checked against the source, as on
every route. A task's declaration includes its code: when SOURCE differs from the
parent's source, `rflow._task_changes` (a static child that never imports the source)
compares the two Python modules and a task keeps the parent's code only when its own
decorated function, every top-level statement outside the task functions and every task
function it refers to are byte-identical. Any other difference, a YAML manifest change, or
a failed comparison changes every task. `resume --run NAME` of a linked run keeps the
same per-task code when SOURCE is the run's exact source. A replayed `run` or `rerun`
whose run is already settled registers no worker and writes nothing. The linked run
stores its parent's run context (`run.context`) as its own, and an ordered task keeps the
parent's stream units. The decision rules and refusal codes are `flow-engine/ARCHITECTURE.md`
("Linked runs"). `restore` operates the restore of an inactive copy (`rflow restore ...`):
deactivate the source, copy it, validate the copy and activate it under a new incarnation,
which settles work that was in flight in the copy by the ordinary recovery rule ("Restore"
there). A PostgreSQL restore is a dump restored into a fresh database that
`RUSTFLOW_POSTGRES_DSN` then names. The route-based `rerun --from-db` and `recovery-*`
commands are unchanged.

`recovery` with `--db` or `--postgres` addresses an engine deployment. Every engine task
whose dispatch was lost, cancelled after admission, or (for a once-only operation) failed
after its body may have started is held and listed; nothing leaves that state without one
recorded action:

| `--action` | Also needs | Effect |
| --- | --- | --- |
| `reconcile-completion` | `--evidence`, `--result` | accepts the retained result of the held dispatch without running it again |
| `established-non-start` | `--evidence` | records that the body never started; the task becomes eligible again |
| `release-exclusion` | `--evidence` | frees the held write scopes for other work; the task stays held and is not run |
| `authorise-repeat` | `--risk possible_overlap_and_duplicate_effects` | permits exactly one more dispatch of the held task |
| `abandon` | | cancels the task; its scopes stay held until released |

`--result` names a JSON file `{"fence": ..., "commit": ..., "outputs": [{"slot",
"codec_contract", "bytes"}]}`: the fence the result was produced under and the exact
output bytes as text. The identical command repeats safely and reports `replayed: true`.
`--actor` is a name without spaces or control characters (at most 128 bytes, such as
`ops@example.com`); `--explanation` is a non-blank sentence on one line without control
characters (at most 2048 bytes). A malformed request (an unknown action, a missing or
foreign flag, missing evidence, a wrong risk text, a malformed actor, explanation or
digest) is `ENGINE_RESOLUTION_INVALID` naming what to change. A refusal by the hold
is `ENGINE_RESOLUTION_REFUSED` with `Stale` (no open hold at that epoch) or `Conflict`
(the record contradicts the action, or a different request already recorded it). Both
record nothing.

`flow-local __engine_read` reads an engine deployment through the shared v2
reader (`flow_store_api::read`), one snapshot per read, on `--db PATH` or
`--postgres`:

| Command (`rflow` spelling) | Reply |
| --- | --- |
| `export-workspace DIR SOURCE... [--failure-messages] [--runs-per-flow N] [--days N] [--keep-generations N]` (`rflow catalog export-engine DIR --db A [--db B ...]` or `--postgres`) | the rustflow.read/2 publication reply ([read model](read-model-v2.md)): `generation`, `cut`, `unchanged`, `window`, `keep_generations` and `pruned`; up to eight SQLite sources |
| `history ARCHIVE [--limit N] [--object-store FILE]` (`rflow history export-engine`) | `{schema:"rustflow.engine-history-export/1", backend, archive, batches:[{manifest, sha256, size}], run_batches:[{batch, file, sha256, size, runs}], pending, archived:{batches, runs}, open_run_batch, automation_evaluations:[{batch, file, sha256, size, automation, first_evaluation, last_evaluation, evaluations}]}`; `--limit` also bounds each evaluation batch |
| `history-compact ARCHIVE` (`rflow history compact-engine`, directory destinations only) | `{schema:"rustflow.engine-history-compact/1", backend, archive, generation, packs:[{generation, layout:{path, sha256, size}, parquet:{path, sha256, size}, batches}], unpacked}`: packs 2–4 acknowledged unpacked batches at a time until fewer than two remain; `generation` is the current one (format 221, [compaction](../development/native-history-export.md#engine-history-compaction-r32-h-r32-p19)) |
| `history-read ARCHIVE [--generation G] [--after BATCH] [--limit N]` (`rflow history read-engine`) | `{schema:"rustflow.engine-history-read/1", backend, archive, generation, current_generation, batches:[{batch, incarnation, manifest:{path, sha256, size}, read_from:{kind:"pack", generation, layout, parquet} or {kind:"batch", parquet}, events:[{event, run, task, epoch, succeeded, outcome_digest}]}], next, open_batch}`: acknowledged batches in batch order (default 64, at most 256), each from the pack of a generation up to `G` or its verified original files |
| `openlineage [--run NAME] [--failure-messages] [--include-evaluations]` (`rflow catalog openlineage-engine [--run-id NAME]`) | `{schema:"rustflow.openlineage-export/1", deployment, namespace, declared:[...], events:[...], skipped:[{run, task, attempt, eventType, eventTime, bytes, reason:"EVENT_TOO_LARGE"}]}`; a skipped declared event is `{event:"JobEvent" or "DatasetEvent", name, eventTime, bytes, reason}` |
| `lineage-emit --to DEST [--to DEST ...] [--object-store FILE] [--events FAMILIES] [--limit N] [--failure-messages] [--include-evaluations]` (`rflow lineage emit --to DEST`; `DEST` a directory or `s3://BUCKET[/PREFIX]` with `--object-store`) | `{schema:"rustflow.lineage-emit/1", backend, namespace, destinations, batches:[{batch, manifest, segment, sha256, size, events, skipped}], acknowledged:{batches, events}, open_batch}` |
| `inspect --run NAME` (`rflow inspect --run-id NAME --attempts`) | `{schema:"rustflow.engine-inspect/1", backend, deployment, read_at_ms, run, invocations:[{task, state, epoch, retries_used, trigger_rule, queue, failure, attempt_timeout_ms, after, accepted, attempts:[{id, epoch, state, worker, started_at_ms, lease_until_ms, ended_at_ms, commit, failure_class, report, generate}], order, gate_decisions}], workers}` (`attempt_timeout_ms`: the plan's `budgets.task_ms`, or null; `lease_until_ms`: the attempt's latest acknowledged lease end; `generate`: the settings the attempt ran under, `{generation, flow_generation, failure_text, resources}`; `order`: each stream unit the invocation occupies, `{stream, position, label, facts, grouped, evidence}` with `evidence` the accepted success owning the unit's facts, `{commit, run, task, accepted_at_ms}` or null; `gate_decisions`: guard 9's retained decisions, `{epoch, kind, gates, cut_ms, decided_at_ms}`, `kind` `admitted`, `skipped` or `failed` and `gates` the stored gate tree with its evidence) |

`history` exports the accepted outcomes (`event_outbox` rows of kind
`succeeded` or `failed`, identified by their commit id) through the existing
Parquet and manifest contract into an unmanaged archive directory. A batch is
reserved by marking its exact rows (`event_outbox.batch`, `history_batch`)
under the history lock before it is written, so an exporter never skips a row
whose transaction commits after a later one (no allocation-order watermark);
a batch published but not acknowledged is reserved again with the same
members and identity and acknowledged once, against the same manifest pin.
`--limit` bounds outcomes per batch (at most 256, the default); one command
publishes until nothing is pending. The archive directory is created
owner-private when absent (its parent must exist).

`ARCHIVE` may instead be `s3://BUCKET[/PREFIX]` with `--object-store FILE`
(the owner-private S3 store configuration, as for artifacts: endpoint and
keys), or the applied `s3://` history destination
([project file](../reference/project-file.md#destinations)). The archive's names are then
keys under the prefix with the same bytes. Each object is placed once with a
conditional `PUT` (`If-None-Match: *`) and never replaced; an object already
there is read and must hold the same bytes, else `HISTORY_BATCH_DIVERGED`
(outcome batches included) and nothing is acknowledged. Every written object
is read back before the pin is recorded. An unreachable store, refused keys
or a missing bucket fail with `HISTORY_ARCHIVE_FAILED`.

Then, from store format 214, `history` archives every finished run (sealed,
every invocation terminal) whose accepted outcomes are all in acknowledged
outcome batches: the `history.export` maintenance job runs the same export
([project configuration](../architecture/project-configuration.md)). Runs are reserved under a `history_run_batch`
(at most 256 runs and, past the first run, 4,096 rows: invocations, pinned
input slices and per-slice records) and written as
one file per batch:

```text
ARCHIVE/runs-<hex>.json   rustflow.history-runs/1, <hex> the batch digest
```

```json
{"batch":"sha256:...","incarnation":"...","namespace":"...","reserved_at_ms":0,
 "runs":[{"run":"...","flow":"etl.orders","revision":"sha256:...","outcome":"succeeded",
   "created_at_ms":0,"finished_at_ms":0,"tasks":2,"digest":"sha256:...",
   "invocations":[{"task":"extract","state":"succeeded","epoch":1,"retries_used":0}],
   "outcomes":[{"event":"COMMIT","task":"extract","epoch":1,"status":"succeeded",
     "outcome_digest":"sha256:...","batch":"sha256:..."}],
   "order_units":[{"task":"extract","stream":"daily","position":"20260102T000000Z",
     "label":"2026-01-02T00:00:00Z"}],
   "gate_decisions":[{"task":"extract","epoch":1,"kind":"admitted",
     "gates":{"previous":"daily","is":"succeeded","otherwise":"wait","reason":"satisfied","...":"..."},
     "cut_ms":0,"decided_at_ms":0}],
   "partitions":[{"domain":"regions","revision":1,"selection":{"keys":["eu","us"]},"count":2}],
   "asset_inputs":[{"task":"load","parameter":"rows","partition":"eu","asset":"dw:regional",
     "state":"bound","commit":"...","slot":"return@eu","source_run":"...","epoch":1,
     "materialization":"..."}],
   "records":[{"task":"extract","asset":"dw:regional","partition":"eu","coverage":"value",
     "commit":"...","slot":"return@eu","order_key":0,"accepted_at_ms":0,"materialization":"...",
     "checks":[{"name":"balanced","severity":"warn","verdict":"pass"}]}],
   "polls":[{"source":"orders","revision":3,"coverage":"batch","commit":"...","task":"extract",
     "epoch":1,"cursor":"...","range":{"...":"..."},"gap":null,"schema":"sha256:...",
     "schema_changed":false,"landed":1,"accepted_at_ms":0}],
   "applications":[{"consumer":"apply.orders","generation":1,"asset":"sales:orders",
     "partition":null,"commit":"...","materialization":"...","state":"confirmed","reason":null,
     "task":"apply","epoch":1,"operation":"...","sequence":1,"admitted_at_ms":0,
     "decided_at_ms":0,"confirmed_commit":"...","changed_rows":2,"receipt":"..."}]}],
 "partition_domains":[{"domain":"regions","kind":"static","revision":1,"definition_revision":1,
   "digest":"sha256:...","definition":{"...":"..."},"members":["eu","us","fr"]}],
 "schema":"rustflow.history-runs/1"}
```

Keys are sorted and the file ends with one newline. `digest` is the
SHA-256 the reservation recorded over the run's fields, `batch` of an
outcome the outcome batch whose `batch-<hex>.json` holds it. `context` is
what started the run (null when nothing recorded one). `order_units` lists the
stream units the run's ordered invocations occupied (stream, position and
display label; empty for a run without an ordered task) and `gate_decisions`
guard 9's retained decisions (`admitted`, `skipped` or `failed`, with the
stored gate tree and its evidence), so a removed run still shows why each
gated task ran or did not. A unit's facts are not run data: they belong to
the stream and are in the static catalog. A partitioned run (store format
217) adds `partitions`, each domain its plan used pinned at submission
(revision, canonical selection, key count), `asset_inputs`, each input slice
an admission pinned (`bound`, `empty`, `missing` or `out_of_range`, with the
record it read), and `records`, each materialization its acceptances wrote
(per slice: `value` or `empty` coverage, commit, slot, order key and every
declared check's verdict). These are in the run's digest only when present,
so an unpartitioned run's digest is unchanged and its entry has none of them.
A capturing run adds `polls`, each poll its acceptances recorded
(source, revision, `batch` or `empty` coverage, commit, cursor after it,
the reported `range`, `gap` and schema digest, `schema_changed`, landed
count), and a consuming run `applications`, each version its consumer ports
were given and that is decided (`confirmed` or `skipped`, with its
materialization, operation, sequence, confirming commit, changed rows and
receipt); `admitted` and `void` rows can still change and are left to the
catalog. Both are in the digest only when present. The rows themselves
belong to the source and the consumer: they outlive the run's removal and
stay in the static catalog.
`partition_domains` holds each domain revision a run in the batch pinned:
the definition at that revision and a static or dynamic domain's members
then (null for a time or multi domain), so a removed run's keys stay
meaningful after the domain changes. A batch without partitioned runs has
no `partition_domains`. The file is
rendered from the runs' rows, written to a synced temporary file and linked
into place without replacing a file; a file already there must hold the
same bytes (else `HISTORY_BATCH_DIVERGED`). The store then records the
file's SHA-256 and size once. A stop between the two
(`RUSTFLOW_HISTORY_CRASH=after-write` exits 86 there, for tests) leaves the
batch open and the next export writes the same bytes. A run removed by
retention names its batch in its tombstone (`archive_batch`), and `flow
deploy inspect` reads the run back from that one file or object (an S3
read bounded by the pinned size), checked against the recorded pin, as `archive: {batch, destination, file, sha256, size, run}`.

`openlineage` writes the declared layer of the exported runs' plans as
static JobEvents and DatasetEvents (`declared`, see
[Declared events](#declared-events)) and standard OpenLineage 2-0-2 run
events (`events`): per attempt a
`START` and, once its dispatch ended, `COMPLETE`, `FAIL` or `ABORT` (expired
or held); the RustFlow run
is their `parent` and `root` with its own `START` and a terminal event once
every invocation is terminal. The reply's `deployment` is the current
incarnation, which stays inside the reply; `namespace` is the job namespace
of every event. A `FAIL` event's
`errorMessage` carries only the failure class (`ValueError`) unless
`--failure-messages` is given; then it carries the stored redacted failure
text, cut to 1,024 bytes with a ` [truncated]` marker. A failure message can
quote row data the redactor does not recognize, so the class-only default
keeps it inside the deployment; `rflow inspect` still shows the message.
`export-workspace` treats each attempt's `error.message` the same way. Each
registered flow's `generate.*` overrides apply: no run of a flow with
`lineage.emit: false` (or `catalog.export: false` for `export-workspace`)
is exported, a flow's `lineage.events` narrows its runs' event families,
and `failure-text.export: class` exports its runs' failure class alone even
with `--failure-messages`.

Each event passes the standard OpenLineage parser before it is written,
bounded by the export's own limit, `MAX_EVENT_BYTES` (256 KiB, in
`crates/flow-cli/src/commands/catalog/engine_lineage.rs`): an attempt with
64 DATA inputs and 64 outputs under 128-byte names, each with its version and
declared in `rflow_task`, and a full failure message stays under three
quarters of it. An event over the limit is not written; it is listed in
`skipped` with its run, task, attempt, type, time and size, and the rest of
the export succeeds.

### OpenLineage identities and facets

The events are a pure function of one reader snapshot and of the plan and
value facts the catalog also reads (`plan_facts::facts`); there is no second
reader of the store.

| Entity | OpenLineage identity |
| --- | --- |
| DAG (a run's job) | job `DAG` in namespace `rflow://ID` |
| Task | job `DAG.TASK`, whose `parent` and `root` are the RustFlow run of job `DAG` |
| RustFlow run | run ID derived from `ID` and the run ID |
| Attempt | run ID derived from `ID` and the attempt ID; an attempt that ended as a checkpoint (`deferred`) and the attempts that continue it are one run, with the first attempt's run ID, its `START` when the first started and one terminal event when the last ended (`ABORT` at the checkpoint when the invocation is cancelled while it waits) |
| Value | dataset `DAG/TASK/SLOT` in namespace `rflow-value://ID`; the accepted value's keyed version ID is its `version` |
| Asset of the plan's structure (bound, or produced and declaring a description, owners, tags or dataset) | dataset named by its asset key (`dw:dim_customer`) in the job namespace `rflow://ID`: exactly one `DatasetEvent` per plan revision, in declared events only |
| Asset materialization | an output of the producing attempt's `COMPLETE`, named by its asset key in the job namespace `rflow://ID` instead of its value dataset (format 212); its value's keyed version ID is its `version` |
| Asset with a declared `dataset` | every reference above, in the events of the plan revisions that declare it, is named by the declared `namespace` and `name` instead, and the dataset (not a column-lineage source) carries `symlinks` naming the asset key in `rflow://ID` with type `RFLOW_ASSET` |

`DAG` is the registered flow the run was submitted as (`rflow deploy submit
--flow`), else the module of its plan's code (`fan_in` for `rflow run
fan_in.py`), else, for a plan without code, the run ID; `rflow_task.dagSource`
says which (`flow`, `module`, `run`). Every run of one workflow therefore
reports to the same jobs and value datasets, and each run and attempt has
its own run ID, except that the attempts continuing a checkpoint share their
first attempt's. An ended attempt in a state that has no event fails the
export with `LINEAGE_ATTEMPT_UNEXPORTABLE`, after naming its run, task,
attempt and state on standard error.

**Namespace.** `ID` is 32 lowercase hexadecimal digits: the first 16 bytes
of SHA-256 over `rustflow/openlineage-namespace/v1`, NUL, the deployment
row's namespace, NUL and the deployment's first incarnation (the earliest
row of `deployment_incarnation`). Every local scratch deployment has the
same namespace word, but each new deployment has its own random first
incarnation, so two deployments never share a namespace and unrelated
workspaces never merge their datasets. Activating a deployment again, or a
copy restored from it, records a new incarnation but keeps the first one, so
its namespace, run IDs and events stay the same. The hash reveals neither
input. Nothing new is stored: the deployment row and its incarnations
already exist.

**Facets.** Every event's `producer` and every facet's `_producer` is
`urn:rustflow:flow-engine:VERSION`, the product version. Standard facets use
the official schemas of the 2-0-2 specification, and the RustFlow facets use
the versioned schemas in `schemas/openlineage/`. Each RustFlow facet states
the evidence level of what it carries: `declared` (the plan states it),
`supplied` (the engine handed the value to the attempt; that is not proof the
task read it), `accepted` (the engine accepted it as the attempt's outcome)
or `observed` (the deployment recorded it).

| Facet | Where | Schema | Content | Level |
| --- | --- | --- | --- | --- |
| `jobType` | every job | `JobTypeJobFacet` 2-0-3 | `processingType: BATCH`, `integration: RFLOW`, `jobType: DAG` or `TASK` | standard |
| `parent` | every attempt run | `ParentRunFacet` 1-1-0 | the RustFlow run and its job `DAG`, and the same as `root` | standard |
| `errorMessage` | `FAIL` attempt run | `ErrorMessageRunFacet` 1-0-1 | failure class, or with `--failure-messages` the redacted message; `programmingLanguage: python` | standard |
| `sourceCode` | a declared task JobEvent, only with `--source` (`generate.source-in-exports: true`) and not for a plan revision a run of a flow with `source-in-exports: false` used | `SourceCodeJobFacet` 1-0-1 | `language: python` and `sourceCode`: the function's source text from the plan's source bundle, decorators through body, at most 32 KiB with a `# [truncated]` line | standard (declared) |
| `version` | every value dataset with a recorded value, and every materialized asset output | `DatasetVersionDatasetFacet` 1-0-1 | `datasetVersion`: the value's keyed version ID (below), never its content digest | standard |
| `outputStatistics` | every materialized asset output, and every output with an observed `arrow/1` schema (`outputFacets`) | `OutputStatisticsOutputDatasetFacet` 1-0-2 | `size`: the stored value's bytes; `rowCount` when the worker observed an `arrow/1` value's rows (below); never `fileCount` | standard (accepted; `rowCount` observed) |
| `schema` | every `COMPLETE` output with an observed `arrow/1` schema | `SchemaDatasetFacet` 1-2-0 | `fields`: each observed field's `name` and `type` (nested `fields` for struct, list and map children), as the worker read them from the encoded stream | standard (observed) |
| `rflow_schema` | every `COMPLETE` output with an observed schema | `urn:rustflow:openlineage:facet:rflow_schema:1-0-0` (`RflowSchemaDatasetFacet-1-0-0.json`) | `format` (`arrow/1` or `npy/1`), the schema `digest`, and each Arrow field's `name` and `nullable`, or an `npy/1` value's `dtype` and `shape` | `observed` |
| `dataQualityAssertions` | a materialized asset output with an evaluated check | `DataQualityAssertionsDatasetFacet` 1-0-2 | one assertion per declared check over it whose verdict is `pass` or `fail`: `assertion` (the check name), `success` (`false` for `fail`) and `severity` (`error` or `warn`); a check that was not evaluated (`error`, `not_run`) has none | standard (accepted) |
| `rflow_materialization` | every materialized asset output | `urn:rustflow:openlineage:facet:rflow_materialization:1-0-0` (`RflowMaterializationDatasetFacet-1-0-0.json`) | `asset`, `partition` when partitioned, `materialization` ID, `commit`, `slot` and every declared check over it (`name`, `severity`, `verdict`: `pass`, `fail`, `error` or `not_run`) | `accepted` |
| `rflow_task` | every task job | `urn:rustflow:openlineage:facet:rflow_task:1-0-0` (`RflowTaskJobFacet-1-0-0.json`) | `dag`, `dagSource`, `task`, `planRevision`; when the plan states them, `code` (`kind`, `module`, `function`, bundle-relative `file`, `line`, `bundle` digest), `retryPolicy` as stored, declared `inputs` (`parameter`, `task`, `slot`, `optional`) and `outputs` (`slot`, `required`, `codec`) | `declared` |
| `documentation` | declared DAG and task jobs with a docstring | `DocumentationJobFacet` 1-1-0 | the plan module's (DAG) or the task function's docstring, as the catalog shows it; `contentType: text/plain` | `declared` |
| `documentation` | described asset dataset | `DocumentationDatasetFacet` 1-1-0 | the declared `description`, `contentType: text/plain` | standard (declared) |
| `ownership` | described asset dataset | `OwnershipDatasetFacet` 1-0-1 | declared `owners` (`name`, `type` when given) | standard (declared) |
| `tags` | described asset dataset | `TagsDatasetFacet` 1-0-0 | declared `tags` (`key`, `value`, or `true` for a key-only tag; `source: declared`) | standard (declared) |
| `columnLineage` | declared outputs named by a `Uses` | `ColumnLineageDatasetFacet` 1-2-0 | `fields: {}`; `dataset`: one `INDIRECT` entry per column of each role a declared `match`, `filter`, `order` or `group` use names | `declared` (each transformation's `description`) |
| `rflow_structure` | declared DAG job | `urn:rustflow:openlineage:facet:rflow_structure:1-0-0` (`RflowStructureJobFacet-1-0-0.json`) | `dag`, `dagSource`, `planRevision`, `tasks` in plan order and `edges` (`from`, `to`, `kind: data` or `control`, `parameter`, `slot`, `optional`) | `declared` |
| `symlinks` | every dataset of an asset that declares its physical `dataset` | `SymlinksDatasetFacet` 1-0-1 | `identifiers`: one `{namespace: "rflow://ID", name: KEY, type: "RFLOW_ASSET"}` | standard (declared) |
| `rflow_asset` | every asset `DatasetEvent` | `urn:rustflow:openlineage:facet:rflow_asset:1-0-0` (`RflowAssetDatasetFacet-1-0-0.json`) | `asset` key, `planRevision`, `roles` (role to columns, as declared) and `bindings` (`job`, `parameter`, `uses` when stated, `usesOrigin`) | `declared` |
| `nominalTime` | the DAG run of a run an automation started (START and terminal event) | `NominalTimeRunFacet` 1-0-1 | `nominalStartTime`: the tick's `scheduled_at` or the interval start; `nominalEndTime`: the interval end when the context has one | standard (observed) |
| `rflow_trigger` | the DAG run of a run an automation started (START and terminal event) | `urn:rustflow:openlineage:facet:rflow_trigger:1-0-0` (`RflowTriggerRunFacet-1-0-0.json`) | `level: observed`, `automation`, `kind` (`schedule`, `sensor`, `condition`, `backfill`, `recovery`), and when the context has them `key`, `upstreamRun` (a run condition's upstream run), `schedule` (the schedule a backfill member follows) and `evaluation` | `observed` |
| `rflow_gate` | every attempt run of an ordered or gated invocation | `urn:rustflow:openlineage:facet:rflow_gate:1-0-0` (`RflowGateRunFacet-1-0-0.json`) | `level: observed`; `units` (each stream unit the invocation occupies: `stream`, `position`, `label`) when it is ordered, and `decision` (`kind: admitted`, the evaluated `gates` tree as stored and `cutTime`, the instant its evidence was read) when guard 9 retained the admission of that attempt's dispatch | `observed` |
| `rflow_partitions` | the DAG run of a partitioned run (START and terminal event) | `urn:rustflow:openlineage:facet:rflow_partitions:1-0-0` (`RflowPartitionsRunFacet-1-0-0.json`) | `level: pinned`; `selections`, each domain the plan uses as pinned at submission: `domain`, `kind`, `revision`, `selection` (`{"keys": [..]}`, `{"range": [F, L]}`, or null when unselected) and `count` | `pinned` |
| `rflow_slices` | a partitioned asset: the task's `COMPLETE` output (level `accepted`), its input (level `pinned`), and the declared task job's input and output (level `declared`) | `urn:rustflow:openlineage:facet:rflow_slices:1-0-0` (`RflowSlicesDatasetFacet-1-0-0.json`) | `asset`, `domain`; accepted: `count` and `slices` (`partition`, `state` `value` or `empty`, `materialization`, `slot` and `version` for a value, each declared check's verdict); pinned: `slices` (`parameter`, `partition`, `state` `bound`, `empty`, `missing` or `out_of_range`, `materialization`, `commit`, `sourceRun`); declared: `ports` (`parameter` and `mapping` or `inferred`, `missing` for an input; `mapping` and `reported` for an output). Above 64 slices, `slices` is replaced by `first`, `last` and the `digest` of the full list, so an event stays bounded; the full list is in the catalog and history | `accepted`, `pinned`, `declared` |
| `rflow_consumed` | a consuming attempt: its input dataset per consumed asset (START and terminal event) | `urn:rustflow:openlineage:facet:rflow_consumed:1-0-0` (`RflowConsumedDatasetFacet-1-0-0.json`) | `level: pinned`; `consumer`, `generation`, `count` and `versions` (`commit`, `materialization`, `partition`, `state` `admitted`, `confirmed`, `skipped` or `void`, `reason`), the versions given at the first admission; above 64 versions, `versions` is replaced by `first`, `last` and the `digest` of the full list. Imported events are never re-emitted | `pinned` |
| `rflow_attempt` | every attempt run | `urn:rustflow:openlineage:facet:rflow_attempt:1-0-0` (`RflowAttemptRunFacet-1-0-0.json`) | `attempt` ID, `epoch`, `state` (the first attempt's on `START`, the last one's on the terminal event); `inputs: {level: supplied}` when the event lists inputs; `outputs: {level: accepted, commit}` on the accepted attempt's `COMPLETE`; `resumed: {attempt, epoch, checkpoints}` on the terminal event of a run whose earlier attempts ended as checkpoints: its first attempt and how many ended so | `observed`, with `supplied` inputs and `accepted` outputs |

An event carries names, digests, numbers and times only: no host or worker
name, local path, parameter value, value byte, source text or (by default)
failure text. A value's `version` is its keyed version ID, the one the
catalog also shows, never its content digest: a content digest would let
anyone who can guess a small value (`1`, `true`) confirm the guess.

**Version IDs.** Each deployment holds a secret version key: 32 random
bytes made when its store is initialized (table `version_key`, format 211),
copied by a restore, unchanged by a new activation, and never shown by the
read model, a CLI command or an export. A value's published version ID is
HMAC-SHA256 under that key of `rustflow/value-version/v1`, a NUL byte and
the 32 bytes of its `sha256:` content digest, as the first 32 lowercase
hexadecimal digits (128 bits). It works on the digest, never on the value's
bytes. The catalog's `outcome_digest` of an engine acceptance is keyed the
same way under `rustflow/outcome-version/v1`, since an outcome digest is
computed from its values' content digests. Equal values in one deployment
share an ID, across replays and activations; the IDs of two deployments do
not match, even for equal values; and a reader outside the deployment
cannot check bytes against an ID. Inside the deployment the content digest
stays the identity: deduplication, artifact keys, `rflow runs inspect` and
rerun checks use it. The key protects what leaves the store, not the store:
a login that may read the store (on PostgreSQL also the `<prefix>_read`
group role) can read the key, as it can read the values themselves. Replaying the same store with the same product version gives
byte-identical events; a consumer deduplicates a replay by `(runId,
eventType, eventTime)`. Value schemas and row counts are only those the
worker observed ([Observed schemas](#observed-schemas)); this export infers
none and emits no column-to-column lineage.

#### Declared events

`declared` states each plan revision the exported runs used, once per DAG
name and revision, as static events (no `run`, no `eventType`), before the
run events and in the same order rules. They are built by one function from
the same snapshot and plan facts (`engine_lineage::declared::events`), and
their `eventTime` is the creation time of the first exported run of that DAG
and revision, so they replay byte-identically.

| Event | Job or dataset | Inputs and outputs | Facets |
| --- | --- | --- | --- |
| JobEvent | `DAG` | inputs: the assets its tasks read; outputs: the assets its tasks write | `jobType: DAG`, `rflow_structure`, `documentation` when the module has a docstring |
| JobEvent | `DAG.TASK`, per task | inputs: the value datasets of its DATA edges (`DAG/PRED/SLOT`) and the assets it reads; outputs: its declared slots (`DAG/TASK/SLOT`; a slot that materializes a declared asset is the asset) and the assets it writes | `jobType: TASK`, `rflow_task` (as on its run events), `documentation` when the function has a docstring; `columnLineage` on outputs as below |
| DatasetEvent | each asset of the plan's structure (bound, or produced and declaring a description, owners, tags or dataset), per revision; named by its declared `dataset` when it has one | none | `rflow_asset` (`bindings` empty for a produced asset); `documentation`, `ownership` and `tags` for what the asset declares (R32-G07), absent otherwise; `symlinks` with a declared `dataset` |

A binding reads its asset unless its uses say only `write` (a `match` with
`write` reads the asset it merges into), and writes the asset when they say
`write`. A value dataset in a declared event has no `version`: nothing was
accepted yet. A binding is not a materialization: a run event names an
asset only as a recorded materialization (below), so an asset a task only
binds is never a run event's output.

RustFlow emits no column-level value lineage for a native task: no
declaration says which input column a value column comes from. `fields` is
always empty. The only column lineage is the declared influence of a `Uses`:
each column of each role a `match`, `filter`, `order` or `group` use names
is an entry of `columnLineage.dataset` with one transformation per use,
`type: INDIRECT`, `subtype` `JOIN`, `FILTER`, `SORT` or `GROUP_BY`,
`description: "declared: Uses(CLAUSE=ROLE)"` and `masking: false`. It is
placed only where the declaration names the output: a written asset carries
the uses of its own binding, and the uses of read-only bindings go to the
task's output when it has exactly one (one slot and no written asset); a
task with several outputs gets none rather than an all-inputs-to-all-outputs
claim. `requires` and `write` are not influences. A plan without `Uses` has
no column lineage. Asset roles are the columns the plan names, not the
asset's schema, so no `schema` facet is emitted for them.

#### Acceptance cases

- R32-G02-1 One job and dataset set: two runs of one workflow give one job
  set (`DAG`, `DAG.TASK`) and one value dataset set (`DAG/TASK/SLOT`), with
  two run IDs per job, `jobType` on every job, `parent` with `root` on every
  attempt and the RustFlow facets' evidence levels.
- R32-G02-2 Every event validates: every event and each of its run, job and
  dataset facets validates against the pinned official OpenLineage 2-0-2
  schemas and the RustFlow facet schemas, with a versioned producer.
- R32-G02-3 Byte-identical replay: exporting the same store again gives the
  same bytes, also after the deployment is activated again.
- R32-G02-4 Separate namespaces: two scratch deployments give different
  namespaces and run IDs for the same job names, and no event names the
  deployment's incarnation, a host, a local path, a value or the failure
  text.
- R32-G03-1 Declared uses are indirect influences: a plan with
  `Uses(match=, order=, write=)` yields a JobEvent per DAG and per task and
  a DatasetEvent per bound asset, and its column lineage is only `INDIRECT`
  entries described as declared, on the written asset.
- R32-G03-2 No uses, no column lineage: a plan without `Uses` yields its
  JobEvents with their declared inputs, outputs and docstrings and no
  `columnLineage` facet.
- R32-G03-3 No field-level lineage: no declared event has a `fields` entry
  or an `inputFields` list, and every declared event validates against the
  pinned official schemas and the RustFlow facet schemas.
- R32-G03-4 Byte-identical declared events: two exports of the same plan's
  store are byte-identical, declared events included.

#### Asset materializations and checks

A task that declares assets on the engine (`rflow run` or `rflow
materialize` without an artifact root, SQLite or PostgreSQL;
`record_assets=True` restates it) has one default-codec output slot per
declared asset key (optional for a subsettable task), `asset_00`, `asset_01`, ... in key order. The engine
records, in the transaction that accepts its success, one `materialization`
row per declared slot present in the outputs (asset key, partition, commit,
run, task, epoch, attempt, slot, stored size, content digest and acceptance
time) and one `check_result` row per declared check (name, asset,
severity and verdict: `pass`, `fail`, `error` or, for a declared check the
task reported nothing for, `not_run`). A verdict never decides the outcome.
A completion reporting a check its task does not declare, twice, as
`not_run`, or over an asset it did not materialize is refused and writes
nothing. The content digest stays inside the store; the export publishes the
keyed version ID. `COMPLETE` names each materialized asset by its key, with
`version`, `outputStatistics`, `rflow_materialization` and, for the checks
that were evaluated, `dataQualityAssertions`.

`DataQualityAssertionsDatasetFacet` 1-0-2 is declared an input dataset
facet; OpenLineage has no output-side assertion facet, and the checks
examine what the attempt produced, so the facet is placed in the output
dataset's `facets`, where its schema (a dataset facet) still validates.
Within one deployment a materialized asset is the current one until a later
acceptance (by acceptance time, then commit) materializes the same asset and
partition: value retention keeps the current materialization's value with
reason `asset` and lets a superseded one follow the value rules.

##### Acceptance cases

- R32-G04-1 Recorded materialization: a `record_assets` task on the engine
  records one materialization per asset in its acceptance's transaction,
  with the output's digest and size, the commit and the attempt, on SQLite
  and PostgreSQL.
- R32-G04-2 Verdict per check: each declared check has one recorded verdict
  with its declared name and severity: `pass`, `fail`, or `not_run` when
  the task reports nothing; a verdict contradicting the declaration is
  refused and writes nothing.
- R32-G04-3 Lineage outputs: `COMPLETE` names each materialized asset by its
  key in `rflow://ID`, with the keyed `version`, `outputStatistics.size`
  and `dataQualityAssertions` (`success: false` for a failed check, no
  assertion for one not evaluated); a bound-only asset is never an output,
  and every event validates against the pinned official schemas and the
  RustFlow facet schemas.
- R32-G04-4 Read model: each asset shows its latest materialization and
  history with keyed versions and bytes, its check results, and a status
  rollup that a failed `error` check makes `check_failed` and a later
  passing verdict makes `healthy`.

#### Observed schemas

When the worker encodes an accepted output with the default codec it
records what the encoded bytes state, nothing more (store format 215):

- an `arrow/1` value (a `pyarrow.Table` or `RecordBatch`, a pandas frame or
  series, a `polars.DataFrame`): each field's name, type and nullability,
  in order, with struct, list and map children, and the row count (the sum
  of the stream's record batch lengths);
- an `npy/1` value (a `numpy.ndarray`): its dtype and shape.

The worker reads the stream's schema and record batch headers, never a
buffer of values: no cell value is read back, stored with the schema or
exported. A `value/1` (JSON) value, a pickled value, a value of a declared
or custom codec, a structured NumPy dtype and a stream the worker cannot
parse record nothing; a schema is never inferred from a value or a
declaration. Types use the Arrow names (`int64`, `double`, `string_view`,
`timestamp[us, tz=UTC]`, `list<int64>`, `dictionary<values=string,
indices=int32>`).

The schema body is the canonical JSON of `format` and `fields` (Arrow) or
`format`, `dtype` (npy); its `digest` is `sha256:` over
`rustflow/observed-schema/v1`, a NUL byte and that body. The digest covers
names, types and nullability only, no count or value, so it is published
as is. Each schema is stored once
per digest (`observed_schema`, kept for the deployment's life) and linked
to the output, with its row count or shape, in the transaction that accepts
the attempt (`output_schema`, removed with its run). A column type change
gives a second digest; both stay linked to the outputs they describe.
`generate.observed-schema: false` in the deployment or a flow override
records nothing for later attempts ([project configuration](../architecture/project-configuration.md)).
A completion the engine reconciles after a lost worker stores no schema.

The read model shows the schema on each invocation output (`schema`, null
when none was observed), the row count in a materialization's
`metadata.rows`, and each asset's `schema_history` (one observation per
digest, newest first, linked to the latest materialization with it);
see [read model v2](read-model-v2.md#observed-schemas). `COMPLETE` carries
`schema`, `outputStatistics.rowCount` and `rflow_schema` for an observed
output.

##### Acceptance cases

- R32-G05-1 Recorded at encode time: an accepted output of an `arrow/1`
  value links one stored schema with its field names, types and
  nullability and its row count, and an `npy/1` value its dtype and shape,
  in the acceptance's transaction, on SQLite and PostgreSQL; a `value/1`
  value links none.
- R32-G05-2 One schema per digest: equal schemas are stored once; a column
  type change gives a second digest, and both remain stored and visible.
- R32-G05-3 Lineage: an Arrow output's `COMPLETE` carries the standard
  `schema` facet and `outputStatistics.rowCount`, and `rflow_schema`; a
  JSON output carries none; every event validates against the pinned
  official schemas and the RustFlow facet schemas.
- R32-G05-4 Read model: the invocation output and the asset's schema
  history show the same schema and digests as the store, and each
  materialization its row count.
- R32-G05-5 No cell value: no cell value of an observed value appears in the
  stored schema, the lineage events or any file of the read-model export.
- R32-G05-6 Setting: `generate.observed-schema: false` (deployment or flow
  override) records no schema for later attempts and keeps the earlier
  ones; it is applied.

### Durable OpenLineage emission

`rflow lineage emit --to DIR (--db PATH | --postgres)` and the maintenance
job `lineage.emit` write the same events durably (design in
[project-configuration.md](../architecture/project-configuration.md)).
Each acknowledged batch of at most 1,024 events (`--limit`) is two files
under `DIR` (created mode `0700`; its parent must exist), files mode `0600`,
named `NAME = RESERVED_MS-HEX`: the batch's reservation time as 16 decimal
digits and its digest's 64 hexadecimal digits, so names sort by
reservation.

- `segments/NAME.ndjson`: the batch's events in event order, one compact
  JSON object and a newline each. A run's terminal event follows every
  other event of its run.
- `manifests/NAME.json`: `{schema:"rustflow.lineage-segment/1", batch,
  namespace, reserved_at_ms, segment:{path, sha256, size, events},
  skipped:[...], dedupe:{run:["runId","eventType","eventTime"],
  declared:["namespace","name","planRevision"]}}` and a newline; `skipped`
  lists the batch's events over the event limit, as the export does. The
  store records the manifest's SHA-256 and size. No file names the
  deployment's incarnation.

The export's `declared` events are emitted too, each once per plan
revision: the store reserves a declared JobEvent or DatasetEvent by its
namespace, name and `planRevision`, not its `eventTime`, so a later export
of the same revision (whose first run retention may since have removed)
emits nothing again, and a new revision emits its own. They precede the run
events of the batch that first holds them.

The segment is placed before the manifest, so a manifest never names a
missing segment, and neither file is ever replaced. `--events` limits new
batches to the listed families (`run`, `job`, `dataset`); `--to` may repeat,
and every destination receives every batch before it is acknowledged. A
stopped emission replays its open batch to the same bytes; a destination
that holds other bytes under that name fails with
`LINEAGE_SEGMENT_DIVERGED`. A declared event's `eventTime` is that of its
revision's first exported run, so if run retention removes that run while
a batch holding the event is still open, its replay differs; remove the open
batch's two files (no acknowledged manifest names them) and emit again. Facets are those of the export above.

A destination may instead be an S3 bucket and key prefix: `--to
s3://BUCKET[/PREFIX] --object-store FILE` (the owner-private S3 store
configuration, as for artifacts, supplies the endpoint and keys; the URL
supplies the bucket and prefix), or an applied `s3://` lineage destination
([project file](../reference/project-file.md#destinations)). The batch's two objects are
`PREFIX/segments/NAME.ndjson` and `PREFIX/manifests/NAME.json`, with the same
bytes as the files. Each is placed with a conditional `PUT` (`If-None-Match:
*`) that never replaces an object: when the name is taken, the object there
is read and must hold the same bytes, or the emission fails with
`LINEAGE_SEGMENT_DIVERGED` and acknowledges nothing. A store that does not
implement the condition (`501`) is written only after the name was read
absent, and every written object is read back. The acknowledgement is
recorded only after both objects of every destination are in place, so a
crash between writing and acknowledging replays to the same objects. An
unreachable store, refused keys or a missing bucket fail with
`LINEAGE_DESTINATION_FAILED`. The write scope is the destination's: a worker
claims `lineage.emit` only when its role is a lineage role and its profile
lists the destination, as for a directory.

#### Acceptance cases

- R32-G06-1 Crash replay: an emission stopped between writing a batch and
  acknowledging it, on SQLite and on PostgreSQL, leaves the batch open, and
  the next emission writes a byte-identical segment and manifest and
  acknowledges it; nothing is emitted twice after that.
- R32-G06-2 No destination, no job: without an applied lineage destination
  (or with `generate.lineage.emit: false`) the `lineage.emit` job is never
  due or claimed, and nothing is written.
- R32-G06-3 Lineage role: a tasks-only worker never claims `lineage.emit`,
  nor a worker whose profile's destinations omit the lineage destination; a
  worker that exits after its tasks emits their events first.
- R32-G06-4 Emitted before removal: while run events are emitted, run
  retention keeps a finished run (`unemitted_lineage`) until its terminal
  event is acknowledged, then removes it with its lineage rows.
- R32-G06-5 Keyed version IDs: lineage `datasetVersion`, the catalog's value
  `version` and an engine `outcome_digest` are the deployment's keyed IDs,
  stable across replay, a new activation and a restore and different
  between deployments; no content digest, outcome digest or the version key
  appears in any event, segment or catalog export.
- R32-G06-6 S3 destination: with an `s3://` lineage destination on
  S3-compatible storage, on SQLite and on PostgreSQL, an acknowledged batch
  is one segment and one manifest object under the prefix holding the bytes
  a directory would. An emission stopped between writing and acknowledging
  leaves the batch open and the next one finds the identical objects in place
  and acknowledges it; an object already holding other bytes is never
  replaced and fails the emission with `LINEAGE_SEGMENT_DIVERGED`, nothing
  acknowledged; and no worker whose role or profile omits the destination
  claims the job.

### OpenLineage import

`rflow lineage imports list | show NAME [--after ORDINAL] [--limit N]
[--raw] | step` and the maintenance job `lineage.import` read the
OpenLineage records of the applied `lineage.imports` (design in
[capture-consumption.md](../architecture/capture-consumption.md);
operation in the
[runbook](../guides/deploy/shared-deployment.md#import-openlineage-events)).
Each prints one JSON document:

- `list`: per import `{name, applied, location, read_location, objects,
  consumed_bytes, occurrences, invalid, raw}`.
- `show`: `{import, applied, location, objects:[{object, consumed_bytes,
  prefix_sha256, records}], occurrences:[{id, ordinal, object, position,
  length, sha256, kind, error, event_type, event_time, producer, run_id,
  state, raw?}], next_after, claims}`, where `id` is
  `IMPORT/OBJECT@POSITION`, `raw` (with `--raw`) the record's exact text and
  `claims` `{runs, jobs, datasets, edges, facets, native_authority:false}`
  computed from the import's projected occurrences, each naming the
  occurrence IDs it rests on.
- `step`: `{recovered_projections, projected, imports:[{import, location,
  status, objects:[{object, status, records, invalid, waiting_bytes}]}],
  native_authority:false}`, an import's `status` `read`, `attention`,
  `unavailable` or `relocated` and an object's `advanced`, `current`,
  `waiting`, `moved` (another importer advanced it first), `diverged`,
  `truncated` or `unavailable`. It exits 1 when any
  import is not `read`.

A record is one line of at most 1 MiB; an object is read whole up to 64 MiB.
Nothing an import reads writes a run, an attempt, a materialization or a
trigger request.

## Limits

The Python body, interpreter, and local environment are trusted: this is not a
sandbox, privilege boundary, resource isolation service, or physical-stop
guarantee for arbitrary subprocesses. Retry is only for deliberately classified
ordinary failures whose task can safely be run again. Arbitrary-exception retry,
retry after ambiguous dispatch, protected operations, general continuation,
asset publication, workflow selection, remote workers, and non-Linux platforms
are not supported by this entry point.
