# Recover a local database

Use the installed Linux preview with SQLite or PostgreSQL 16 over a trusted
local Unix socket. Recovery covers unconfigured scalar/control DAGs, linked
targets and bounded local artifacts. It also covers configured scalar graphs
and managed-object cuts: unconfigured managed JSON, configured JSON, trusted
pickle v1 and packaged custom codecs, and stock named-output graphs. On
PostgreSQL the objects may be in the local CAS or a
[configured versioned S3 bucket](#restore-objects-held-in-a-versioned-s3-bucket).
On both stores such a cut can be restored inactive, verified and then
[deliberately activated under a fresh incarnation](#activate-a-restored-cut)
to run its queued work. An activated copy can itself be fenced and restored
again. A scalar checkpoint graph, settled or with its continuation
[still waiting](#copy-and-activate-a-scalar-checkpoint-cut), supports inactive
copies under fresh incarnations on both stores, and activation when it has no
absolute cutoff. Settled unconfigured linked JSON supports passive
PostgreSQL validation, a settled
[selected named-slot consumer](#passive-copy-of-a-settled-sqlite-linked-named-consumer)
supports passive SQLite copy and validation, and so does the bounded typed
manual orders capture below. These, scalar cutoff graphs, ordered sensor
copies and owner-attested capture remain
[passive-only](#routes-that-stay-passive). Remote workers, high availability
and protected-operation reconciliation are outside this runbook.

Choose one authoritative destination. Keep the source fenced, stop its runner
and isolate any old workers. Deactivation fences database writes; it does not
prove that a task process stopped or that an external effect did not happen.
Do not activate multiple copies or run two recovery operators concurrently.

## Restore an execution-engine deployment

A plain value plan (scalar, JSON, named-output, fanout, join or linked
values, with or without an artifact root) runs on the execution engine, and
its deployment is restored with [`rflow restore`](../reference/cli/restore.md).
The older `recovery-status`, `recovery-deactivate`, `recovery-copy`,
`recovery-validate` and `recovery-activate` commands run the matching
`rflow restore` verb on such a deployment and print its report:

```sh
rflow restore status --db original.sqlite
# Set old to the incarnation in the status report.
rflow restore deactivate --db original.sqlite --expect-incarnation "$old"
rflow restore copy --db original.sqlite --target-db recovered.sqlite \
  --expect-incarnation "$old"
rflow restore validate --db recovered.sqlite --expect-incarnation "$old" \
  --artifact-root "$cas"
rflow restore activate --db recovered.sqlite --expect-incarnation "$old" \
  --artifact-root "$cas"
```

On PostgreSQL, deactivate the source, then dump and load it offline into a
dedicated database; the loaded copy keeps the original inactive identity,
and the DSN selects it for `validate` and `activate`.

- An active deployment is never copied (`ENGINE_RESTORE_COPY`) or validated
  (`RESTORE_ACTIVE`). A second deactivation is refused (`ENGINE_REJECTED`),
  and a wrong `--expect-incarnation` is refused by name
  (`ENGINE_RESTORE_INCARNATION`).
- Copy copies metadata only, into a new owner-only (`0600`) database like
  a fresh deployment, so every read command opens it. Validation verifies
  every retained value, the selected slot and any unselected sibling, in the given store, and lists
  each missing, corrupt or swapped object, and each damaged link, binding,
  receipt or output row, as a problem (exit 1). Activation is refused while
  there is a problem (`RESTORE_REFERENCE`).
  [`artifact-restore`](rerun-details.md#restore-one-named-output-slot) puts
  back an exact backup, replaces a corrupt object and reports what it found.
- Failed, settled and unstarted runs are all restore cuts. Activation
  installs a fresh incarnation; resuming the copy runs only work that never
  ran, on workers of that incarnation, and a settled run reports its
  retained outcome without dispatching.
- `rflow inspect --run-id` and the SDK `inspect_run` read a copy with the
  authoring files and the store offline, and with a read-only role.
- Resume with a missing or different artifact root does not fail: the
  command waits for a worker that can reach the run's store.
- An execution-engine deployment is not bound to its physical PostgreSQL
  database. A logical reload of a backup taken while it was active comes up
  **active** under the original incarnation. Dropping the database ends the
  surviving runner's session, so that runner stops, but any process started
  later with the original configuration is admitted. Fence the reload with
  `rflow restore deactivate` before you start anything against it, then
  validate and activate it under a fresh incarnation. Activation settles the
  copied live attempts as holds.

A store that holds an old route's plain run stays on that route: a SQLite
file the old route opens, or a PostgreSQL database prepared with
`provision-postgres` for a first run pinned with `--expect-incarnation`. The
engine neither converts it nor creates a second deployment beside it, and
the sections below apply. A SQLite file that neither route opens (an unknown
or damaged format) is refused by name with `ENGINE_STORE_FORMAT`. Other
old-route deployments in PostgreSQL schema `flow_native_v1`, such as approved
runs, hold no plain runs: a plain run in the same database deploys the engine
beside them in schema `flow_native_v2`.

## Resume after runner loss

Use `rflow inspect --db run.sqlite` to read the retained run. Resume with the
original source and database: `rflow resume dag.py --db run.sqlite`. For
dedicated PostgreSQL, select the original database with the normal Unix-socket
`RUSTFLOW_POSTGRES_DSN` and use `rflow inspect --postgres` and
`rflow resume dag.py --postgres`. Accepted
tasks keep their original results. By default an interrupted dispatch becomes
held after its lease expires; a fresh runner can still run eligible independent
tasks.

For an unconfigured scalar DAG on SQLite or a scalar DAG on dedicated Unix-socket
PostgreSQL, an author can explicitly permit a task
to run again after losing a dispatched attempt:

```python
from rflow.local import task


@task
def extract():
    return -7


@task(inputs={"value": "extract"}, loss_policy="retry_safe")
def normalize(value):
    return abs(value)
```

Choose this only when another execution is safe even if the old process already
acted or is still running. Expiry fences the old attempt's acceptance; it does
not stop its process or roll back effects. The resumed task uses a fresh attempt
of the same invocation. Return types do not determine repeat safety.

This declaration does not enable retries for a classified failure and cannot
be combined with `retry` or `deadline_at_ms` on the same task. It does not
authorize selected reexecution, replay of a prepared acceptance, or recovery
of an uncertain protected destination apply. Plans using assets, managed
output codecs, artifacts, `all_done`, or deferral are outside this option,
except that on a checkpoint root the same declaration permits
[re-entry from its committed checkpoint](resume-details.md#re-enter-a-checkpoint-after-losing-its-continuation)
after a lost continuation.
A prepared
completion with no confirmed receipt remains held even under `retry_safe`.
For an [YAML DAG](yaml-dag-details.md#opt-in-to-recovery-after-losing-a-running-task),
declare `loss_policy: retry_safe` and resume with both original files.
The opt-in covers resuming the original database after runner loss; copy and
restore with the opt-in are outside this journey. PostgreSQL recovery
commands refuse opted-in graphs, including activation of an inactive dump/load.

## Require manual recovery for a once-only scope

On Linux with SQLite or a dedicated local PostgreSQL 16 database (`--postgres`),
declare the asset or partition a task's effect covers when RustFlow must
never start it again automatically after it may have acted:

```python
from rflow.local import task


@task(once={"asset": "warehouse:orders", "partition": "2026-11-29"})
def load_orders():
    ...


@task(once=[{"asset": "warehouse:audit"}, {"asset": "warehouse:orders", "partition": "2026-11-30"}])
def load_next_day():
    ...
```

Omit `partition` to cover the whole asset, which overlaps all of its
partitions. Keys use 1–128 letters, digits, `_`, `-`, `.` or `:`; a task
lists at most eight scopes, and scopes in one DAG must not overlap. In an
[YAML DAG](yaml-dag-details.md#require-manual-recovery-for-a-once-only-scope)
use the same mapping, or list of mappings, under `once:`.

RustFlow records the admission before the body can start and keeps it after
success or failure:

- If the worker is lost, the task is held (`rflow inspect` shows `held`) with
  reason `prior_dispatch_unresolved`. Lease expiry, `rflow resume`, concurrent
  resumes and restarts do not release it, and downstream tasks stay blocked.
- A `retry` policy on the task never repeats it. A `RetryTask` failure is
  final and keeps the scope reserved.
- `rflow rerun` refuses any selection that would execute a once task again,
  including through `--include-downstream` or `--include-upstream`, before
  it creates a target. Unrelated tasks can still rerun and read the once
  task's accepted value. Changing or removing the declaration makes `flow
  resume` and `rflow rerun` refuse the edited DAG.
- Independent scopes and tasks continue in the same run.

Inspect and resolve the hold with the commands in the next section:
`rflow recovery list "$DB" --limit 10`, `rflow recovery hold "$DB"
local-preview-v1 "$REVISION" "$TASK"`, and `release-without-repeat` to
release exclusion while keeping the once admission. The revision is the
`parent_revision` reported by `rflow rerun ... --dry-run` for an unaffected task.
Resolve a held once task in one of two ways; neither stops an old process.

**The effect completed: reconcile its result without running it again.**
After checking the destination, record the task's result (`null`, `true`,
`false` or a 64-bit integer) for the exact held attempt and generation:

```sh
rflow recovery reconcile-once "$DB" "$NAMESPACE" "$INCARNATION" \
  local-preview-v1 "$REVISION" "$TASK" "$ATTEMPT" "$HOLD_GENERATION" "$VALUE" \
  "$ACTOR" "$REASON" --json
rflow recovery once-reconciliation "$DB" local-preview-v1 "$REVISION" "$TASK" --json
rflow resume dag.py --db "$DB"
```

One native transaction accepts that value as the task's result and records
the actor, reason, original attempt and scopes, and a new resolution
generation. The once admission is kept, so the task never runs again. The
next `rflow resume` runs downstream tasks with the reconciled value. An exact
replay returns the retained record; a different value, actor or reason, a
stale attempt or generation, a failed task or a hold with a recorded
deliberate repeat is `ONCE_RECONCILE_DENIED` without a record. After
`ONCE_RECONCILE_UNKNOWN_CHECK_HISTORY` read `once-reconciliation` before
acting. The SDK equivalents are `reconcile_once` (raising
`OnceReconcileUnknown`) and `once_reconciliation_history`. On PostgreSQL
replace `"$DB"` with `--postgres-socket "$SOCKET_DIR" 5432 "$DATABASE" "$ROLE"`
(an owner-private socket, as for
[`release-without-repeat`](#release-protected-exclusion-without-permission-to-repeat));
the `once-reconciliation` read then also takes `"$NAMESPACE" "$INCARNATION"`
before the invocation, and `rflow resume dag.py --postgres` continues the run.
The SDK functions take a `PostgresRecoverySocket` in place of the path.

**Deliberately retry it.** Record one deliberate repeat with
`rflow recovery repeat-once` (next sections), naming the derived replacement
`local-preview-repeat-v1 "$REVISION" "$TASK"`; any other replacement is
denied. Recording submits that replacement with the original's definition,
inputs, output contract and scopes, but runs nothing. The next `rflow resume`
on the original source and database reserves the replacement under the
recorded decision, takes a fresh dispatch grant and runs the task body once
on the original's pinned inputs. Concurrent resumes cannot run it twice, and
the decision cannot be used again. When the replacement succeeds, the same
native transaction accepts its value as the original task's result
(`once-reconciliation` reports `adopt_deliberate_repeat` with the
replacement receipt) and downstream tasks use it. If the replacement is lost
it stays held under its own selector (`local-preview-repeat-v1`); reconcile
that hold with `reconcile-once` to resolve both, as no further repeat is
allowed. A failed replacement, or a once task whose failure was accepted,
cannot be reconciled or repeated: accepted outcomes are immutable.

The admission belongs to the database. A new `rflow run` against the same
database is refused, but a different database is a separate deployment and
does not see the hold. Keep one authoritative database per protected target.
The declaration requires an unconfigured scalar `run`, `resume` or `rerun`
on SQLite or dedicated Unix-socket PostgreSQL. On PostgreSQL the admission,
hold on loss, refusal of an automatic repeat, exact resume comparison,
`reconcile-once`, a recorded `repeat-once` replacement run by `rflow resume
--postgres` and adopted on success, a lost replacement's reconciliation,
[`release-without-repeat`](#release-protected-exclusion-without-permission-to-repeat),
run-wide cancellation and `rflow rerun --postgres` of unaffected tasks behave
as on SQLite, with the same denial codes and records. Managed outputs, artifacts,
named outputs, assets, control rules, deadlines, checkpoint deferral,
`loss_policy`, extended retry budgets and recovery copy are refused.
Native fencing does not stop an old process or prove its effects.

### Once scopes on a scheduled root

The same declaration is accepted on the scalar root of a
[scheduled task](local-schedules.md#run-a-daily-task)
(daily, weekly, monthly or hourly cadence). There, a partition key may
contain the literal token `occurrence.period`. Each occurrence replaces it with
its period on the schedule clock: the epoch day, or the epoch hour on an hourly
schedule. A key without the token names one scope shared by every occurrence:

```python
@task(once={"asset": "warehouse:orders", "partition": "day-occurrence.period"})
def load_orders():
    ...
```

Here the 20 000th civil day binds `warehouse:orders` partition `day-20000`.
The token is refused in asset keys and on every other route. The resolved scopes
are a function of the provisioned plan, which the catalog cut pins, and of the
occurrence. `launch-task` and `backfill-launch` bind the scopes to the admitted
root in one native transaction before its first claim. The claim then reserves
the scopes and records the once admission, as on the unconfigured route.

- A lost or killed launch leaves the occurrence held after its lease expires.
  `launch-task`, `backfill-launch` and any later schedule or backfill whose
  occurrence resolves an overlapping scope are refused with
  `DAILY_TASK_ONCE_SCOPE_HELD`. While the hold is unresolved, later occurrences
  of the same schedule wait, as for any unsettled root.
- After a success, a failure, a reconciliation or a release without repeat,
  any other root resolving an overlapping scope is refused with
  `DAILY_TASK_ONCE_SCOPE_RETAINED`. The scope is never executed again
  automatically, including by a new schedule or an edited plan. A
  `backfill-launch` checks this before admitting the selected day, so the
  selection can `backfill-skip` that day and continue with the other days.
- `wake-once` makes the same check before it admits the selected occurrence
  and refuses with `DAILY_TASK_ONCE_SCOPE_HELD` or
  `DAILY_TASK_ONCE_SCOPE_RETAINED`. The wake's evaluation is still accepted;
  nothing is admitted. The occurrence stays queued and later days of that
  schedule wait behind it. Settle a retained scope with
  `rflow schedule skip-task PROFILE EVALUATION_ID REQUEST_KEY --reason "…"`.
  For a held scope, wait for its resolution first; every resolution leaves
  the scope retained, so the occurrence is then skipped the same way.
- Another root can still claim the scope after a wake admitted this
  occurrence but before its `launch-task` claimed it. `launch-task` then
  refuses with `DAILY_TASK_ONCE_SCOPE_RETAINED` (or `_HELD`), and the admitted
  root keeps its schedule's later days waiting.
  `rflow schedule cancel-task PROFILE EVALUATION_ID REQUEST_KEY` settles it.
  In one native transaction it checks that the root is bound to its resolved
  scopes, was never claimed, and that another invocation retains an
  overlapping scope, then cancels it before dispatch. It reports
  `cancelled_before_dispatch` with `retained_by` (that invocation, its attempt
  and `running`, `held`, `released_without_repeat` or `accepted`) and the
  resolved `once.scopes`. A replay, and `resolve-task` afterwards, report the
  same result; `launch-task` refuses with `DAILY_TASK_NOT_CLAIMABLE`. The
  schedule then admits its next occurrence. Any other root, including one
  with an open scope, one already claimed or held, and an accepted one, is
  refused with `DAILY_TASK_NOT_CANCELLABLE` and is unchanged. `backfill-launch`
  admits and claims in one command; `cancel-task` reads only wake handoffs.
- `resolve-task` reports `held` with the hold's `attempt`, `epoch` and
  `generation`, the resolved `once.scopes`, and the derived
  `once.repeat_replacement` selector.

Resolve a held occurrence with the [`rflow recovery`](#release-protected-exclusion-without-permission-to-repeat)
commands, using the root's `trigger-run-v1:` run, the revision and the task
from `resolve-task`:

- `reconcile-once` accepts the operator-confirmed value without running the
  body. `resolve-task` then reports `accepted` with `once_resolution`, and the
  schedule admits its next occurrence.
- `repeat-once`, naming exactly the reported `once.repeat_replacement`
  (`trigger-repeat-v1:` run, same revision and task), records one deliberate
  repeat. The next `launch-task` or `backfill-launch` of that occurrence
  reserves the recorded replacement, takes a fresh dispatch grant and runs the
  body once. When the replacement succeeds, the original adopts its accepted
  value. A lost replacement stays held under its own selector; reconcile it.
- `release-without-repeat` releases exclusion and keeps the once admission.
  `resolve-task` reports `released_without_repeat`. The occurrence is never
  repeated, and the schedule admits its next occurrence.

The scheduled route has the same limits as the unconfigured route. PostgreSQL,
sensor-requested roots and the stock capture or campaign routes do not accept
`once`.

## Release protected exclusion without permission to repeat

On Linux with local SQLite or a dedicated local PostgreSQL 16 deployment, the
deployment owner can release the original protected hold without authorizing
another attempt. Use this only if it is
safe for other admitted operations to use the released scopes even if the
old process or a delayed request could still act. This action does not stop a
process, assess its effects, prove non-start, accept an outcome, or establish
that the destination is safe. Keep the hold if releasing exclusion is unsafe.

Use the absolute database path in a trusted owner-controlled directory. The
database must be owner-private. The database owner's effective Unix UID is
the authorization boundary; `ACTOR` is that owner's attributable operator
label, not a separately authenticated username. Use a stable, non-secret
`REASON` code. Obtain the deployment identity from `rflow recovery authority`,
and copy the exact attempt and hold generation from the original hold:

```sh
rflow recovery authority "$DB" --json
rflow recovery list "$DB" --limit 32 --json
rflow recovery hold "$DB" "$RUN" "$REVISION" "$TASK" --json
rflow recovery release-without-repeat "$DB" "$NAMESPACE" "$INCARNATION" \
  "$RUN" "$REVISION" "$TASK" "$ATTEMPT" "$HOLD_GENERATION" "$ACTOR" "$REASON" --json
rflow recovery exclusion-release "$DB" "$RUN" "$REVISION" "$TASK" --json
```

For PostgreSQL, read `NAMESPACE` and `INCARNATION` with
`rflow recovery-status --postgres`, then replace `"$DB"` with an explicit
Unix-socket endpoint. Reads also name the expected deployment:

```sh
rflow recovery hold --postgres-socket "$SOCKET_DIR" 5432 "$DATABASE" "$ROLE" \
  "$NAMESPACE" "$INCARNATION" "$RUN" "$REVISION" "$TASK" --json
rflow recovery release-without-repeat --postgres-socket "$SOCKET_DIR" 5432 "$DATABASE" "$ROLE" \
  "$NAMESPACE" "$INCARNATION" "$RUN" "$REVISION" "$TASK" "$ATTEMPT" "$HOLD_GENERATION" \
  "$ACTOR" "$REASON" --json
rflow recovery exclusion-release --postgres-socket "$SOCKET_DIR" 5432 "$DATABASE" "$ROLE" \
  "$NAMESPACE" "$INCARNATION" "$RUN" "$REVISION" "$TASK" --json
```

The release needs a socket directory owned by the operator's effective Unix
user with mode 0700, a socket created with `unix_socket_permissions=0700`, and
passwordless local (peer) authentication for a role allowed to write the
native schema. Otherwise it is denied before connecting. No DSN, password,
libpq environment or TCP connection is used.

The SDK exports `inspect_recovery_hold`, `release_without_repeat`, and
`exclusion_release_history` through `rflow`. For PostgreSQL pass
`PostgresRecoverySocket(socket_dir, port, database, role)` in place of the
database path; the two read functions then also take `namespace=` and
`incarnation=`. The SDK calls `rflow` on `PATH` by
default; use the installed console script or pass its path as `native_executable`.
The release records the full
original hold and scopes, deployment identity, actor, reason and the native
resolution generation. If a reply is lost (SDK `ExclusionReleaseUnknown`),
inspect history and compare the original identity, actor and reason before
acting. An exact replay in the same active deployment returns the same record;
changing the selector or attribution does not replace it.

Separate operation/application keys or once-only asset/partition guards still
bar repeats. A fresh operation can use released scopes when its own admission
allows it. This route supports original operation-keyed ungated and write-once
holds with durable guards for possible dispatch. It refuses mere reservations,
sealed non-start, and holds without independent admission guards. Dedicated
destination-reconciliation recipes, assessed inbox stop and shared operation
are separate. A release is never permission to repeat; use the next section
for a deliberate repeat.

## Record a deliberate repeat of a held once-only scope

On Linux with the same owner-private SQLite path or PostgreSQL socket, the
deployment owner can record one deliberate exception for a held write-once
original: permission for one named replacement to act on the same scope even
though the original may have acted. Use it only if possible overlap and
duplicate effects are acceptable; nothing here stops the old process or
assesses its effects. The replacement must already be submitted as a gated
write-once invocation with the original's definition, inputs, output contract
and exact write scopes in the same deployment. The original must be held after
an authorized or ungated dispatch, not sealed as non-start or abandoned.

```sh
rflow recovery hold "$DB" "$RUN" "$REVISION" "$TASK" --json
rflow recovery repeat-once "$DB" "$NAMESPACE" "$INCARNATION" \
  "$RUN" "$REVISION" "$TASK" "$ATTEMPT" "$HOLD_GENERATION" \
  "$REPLACEMENT_RUN" "$REPLACEMENT_REVISION" "$REPLACEMENT_TASK" \
  "$ACTOR" "$REASON" possible_overlap_and_duplicate_effects --json
rflow recovery once-recovery "$DB" "$RUN" "$REVISION" "$TASK" --json
```

For PostgreSQL replace `"$DB"` with `--postgres-socket "$SOCKET_DIR" 5432
"$DATABASE" "$ROLE"`; the `once-recovery` read then also takes `"$NAMESPACE"
"$INCARNATION"` before the invocation. The last operand is the explicit risk
acceptance and has no default. The SDK equivalents are `repeat_once` (keyword
arguments, `risk="possible_overlap_and_duplicate_effects"`) and
`repeat_once_history`.

The record is stored separately from any release: the full original hold and
scopes, deployment, named replacement, actor, reason and the risk label.
Recording does not release exclusion, reserve the replacement or start
anything, and a queued repeat stays blocked. The decision is spent by one
explicit replacement run. On the [once route](#require-manual-recovery-for-a-once-only-scope)
`rflow resume` runs it; for other gated once originals only the trusted native
replacement worker runs it. After that run,
or after a different decision, further repeat decisions on the hold are
denied, and the original and other queued repeats stay refused.

A changed attempt, generation, deployment, replacement, actor or reason is
`DELIBERATE_REPEAT_DENIED` without a record; an exact replay returns the
original record, also after the replacement ran. After
`DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY` (SDK `RepeatOnceUnknown`), read
`once-recovery` before acting. Releasing exclusion without repeat records no
such decision, and a released hold can no longer receive one.

A held stock append-inbox delivery uses its own installed resolution:
reconcile an original that the inbox applied, or seal a reservation that was
never authorized. A seal request for an attempt whose dispatch was authorized
is refused with `DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED` before anything is
written. See
[settling a held inbox delivery](local-captures.md#settle-a-held-inbox-delivery).

## SQLite

Use private paths on persistent local storage. Stop the runner and keep the
source WAL with the database; do not copy its main file by hand.

```sh
rflow recovery-status --db original.sqlite
# Set old to the incarnation in the status report.
rflow recovery-deactivate --db original.sqlite --expect-incarnation "$old"
rflow recovery-copy --db original.sqlite --target-db recovered.sqlite \
  --expect-incarnation "$old"
rflow recovery-validate --db recovered.sqlite --expect-incarnation "$old"
rflow recovery-activate --db recovered.sqlite --expect-incarnation "$old"
rflow recovery-status --db recovered.sqlite
```

### Passive copy of configured SQLite objects

For a Python or YAML graph, configured or not, with built-in
JSON v1, explicitly trusted pickle v1 or a packaged custom codec, or a
configured graph of scalar tasks without managed objects,
each invocation must have a terminal accepted receipt, a native
cancellation before dispatch (epoch zero, with no attempt or receipt), or
be queued and never dispatched (epoch zero, with no attempt or receipt).
Stop the runner before fencing the source. A live or uncertain attempt
or a waiting retry makes this recovery route refuse. Completed
retry history is retained, including its original eligibility and attempt
identities. Inspection continues to show the cancelled member without
granting it a dispatch.

```sh
rflow recovery-status --db original.sqlite
rflow recovery-deactivate --db original.sqlite --expect-incarnation "$old"
rflow recovery-copy --db original.sqlite --target-db retained.sqlite \
  --expect-incarnation "$old" --artifact-root /absolute/private/cas
rflow recovery-validate --db retained.sqlite --expect-incarnation "$old" \
  --artifact-root /absolute/private/cas
rflow inspect --db retained.sqlite
```

Status, deactivation and `inspect` use retained metadata without the CAS. Copy
and validation verify accepted bytes against the retained codec descriptors
and exact artifact references. Authoring files and Python decoder packages are
not needed: recovery does not import task code or decode objects. A missing,
corrupt, or substituted object prevents publication or validation. The copied
database retains the original incarnation and receipts and
stays inactive, and neither it nor the fenced source can resume. Continue
only by [activating the copy](#activate-a-restored-cut). Keep the
original CAS separately; the copy contains only SQLite metadata.

### Passive copy of a settled SQLite named pair

An [named-output graph](local-python-tasks-details.md#pass-one-slot-from-two-named-outputs-on-sqlite),
authored in Python or [YAML](yaml-dag-details.md#pass-named-outputs),
can be retained after the producer has succeeded and each of its one or two
scalar consumers has succeeded or is still queued and never dispatched.
Stop the runner, then use the same `recovery-status`, `recovery-deactivate`,
`recovery-copy`, and `recovery-validate` commands as above. Supply the
original `--artifact-root` to copy and validation. The destination must be
a new database path.

The copy keeps the original inactive incarnation, immutable plan, and exact
producer and each consumer's receipt. Copy and validation verify **both** required
objects against their retained codec bounds and artifact references, including
any slot the consumers did not select. Missing, corrupt, or crossed evidence
prevents a copy from being published. Dispatched-but-unsettled, held,
cancelled, or failed named tasks make the graph ineligible.

If you have an exact backup for a missing slot, use
[`artifact-restore --slot`](rerun-details.md#restore-one-named-output-slot)
before retrying an unconfigured copy. For an execution-engine deployment,
`rflow restore copy` copies the metadata, `rflow restore validate` lists each
output whose stored object is missing or damaged, and the same
`artifact-restore --slot` command, given the copy's `--db`, puts one back
([Task values and storage](values-and-storage.md#store-large-values)).

Recovery does not import the source or decode the objects. `rflow inspect`
reports the retained pair with both authoring files and the CAS offline.
The destination contains only SQLite metadata; keep the original CAS
separately. Resume on either inactive database is refused; to continue the
copy, [activate it](#activate-a-restored-cut).

### Passive recovery of configured named JSON

On stock SQLite and dedicated Unix-socket PostgreSQL, one configured stock
producer with two required JSON slots and one or two scalar consumers is
eligible after the producer succeeds and each consumer has succeeded or is
still queued and never dispatched. A fanout is also eligible if exactly one
consumer was [cancelled before dispatch](cancel-details.md#configured-stock-named-json-consumers)
at epoch zero with no attempt or receipt, and the producer and independent
sibling both succeeded. This includes a sibling that completed under an exact
replacement policy. Status, deactivation and validation match each original
attempt to its admission policy and worker registration, and check each
consumer's binding to its selected producer slot. Dispatched-but-unsettled,
held, failed, crossed, damaged, or any other cancellation history is refused.

On SQLite, use the named copy commands above. On PostgreSQL, follow the
[configured offline dump and load](#passive-validation-of-configured-postgresql-json)
and validate the isolated load under the **original** incarnation. The
PostgreSQL `recovery-copy` rekey command refuses configured named history.
Copy and validation require exact bytes for **both** named slots in the
trusted local artifact root, including the cancelled consumer's slot.

After verification, `rflow inspect` can read either backend's inactive copy
with source and CAS offline. The copy retains the original
inactive incarnation, producer bundle, successful consumer receipts, and the
admission history. A cancelled consumer remains cancelled with no
attempt or receipt. Plain and linked resume of the inactive copy are
refused; [activation](#activate-a-restored-cut) is the only way
to continue it.

### Passive copy of a settled SQLite linked named consumer

For a [selected named-slot rerun](rerun-details.md#recover-one-failed-named-slot-consumer),
fence and copy the **linked target**, after its one consumer has accepted a
first-attempt terminal receipt. Use the SQLite status, deactivation, copy and
validation commands above with the linked target's original incarnation.
Supply the local `--artifact-root` to copy and validation. The linked target
and its metadata copy keep that same inactive incarnation; activation and
linked resume are refused.

Copy and validation check the original consumer's `input_read` receipt, the
original producer receipt and complete named bundle, and the linked consumer's
own acceptance. The only required CAS bytes are those of the selected
producer slot. The original parent database, authoring files, and the
unselected slot's bytes are not needed. `rflow inspect` on the verified copy
also works with the CAS offline. Missing or occupied corrupt objects,
crossed receipts and pending or held targets are refused. Other unconfigured
managed-object links are outside this SQLite passive route.

### Passive copy of settled manual orders polls

For [`capture poll` on `sample-orders-v1`](local-polls.md#poll-a-sealed-orders-snapshot),
this route validates the entire history from revision 1 through the current
checkpoint, with no gaps. It accepts 2–32 settled windows, counting both
nonempty batches and completed-empty polls against the existing 32-entry
capture page bound. Every receipt must carry the typed manual reader's
definition pin. Raw `capture record`, older indistinguishable receipts,
mixed histories, and unresolved work are refused.

Stop the writer and fence the source under its reported incarnation. Provision
every accepted landing object under the original namespace in a trusted local
CAS root. Completed-empty polls require no object, and an all-empty history
requires no CAS root. The original orders snapshots are unnecessary:

```sh
rflow recovery-status --db ./orders-polls/native.sqlite
rflow recovery-deactivate --db ./orders-polls/native.sqlite --expect-incarnation "$old"
rflow recovery-copy --db ./orders-polls/native.sqlite --target-db ./retained/native.sqlite \
  --expect-incarnation "$old" --artifact-root /absolute/private/retained/cas
rflow recovery-validate --db ./retained/native.sqlite --expect-incarnation "$old" \
  --artifact-root /absolute/private/retained/cas
rflow capture checkpoint ./retained sample-orders-v1
```

Use a pre-existing private destination directory. Copy verifies the exact
length and digest of every required landing in the supplied CAS before
publishing the database. The inactive copy preserves all original receipts,
the checkpoint and accepted cut, and every landing reference and its original
acceptance clock. Checkpoint, pending selection, and acceptance recency remain
readable with the CAS offline. The copy grants no activation, check admission,
or consumer replay.

If a landing is missing from the workspace's CAS, use
[`capture repair-landing`](local-polls.md#repair-a-missing-orders-landing)
with the original exact selector and backup before retrying verified recovery.
An inactive workspace can be repaired without reactivating it.

## PostgreSQL

Keep the source DSN selected while running `recovery-status` and
`recovery-deactivate` with `--postgres`. Record the inactive incarnation. Use
PostgreSQL's `pg_dump` and `pg_restore` to transfer the inactive database into a
separate, empty, dedicated database isolated from runners. Manage the dump as
private data. Check the source and destination names explicitly; the recovery
commands act on the selected DSN, not a guessed copy. Point the DSN at the
isolated destination before these commands:

```sh
rflow recovery-status --postgres
rflow recovery-validate --postgres --expect-incarnation "$old"
rflow recovery-activate --postgres --expect-incarnation "$old"
rflow recovery-status --postgres
```

For this unconfigured route, the destination must already be inactive. Do
not expose it to workers until validation and activation succeed.

A backup taken while the source was **active** (for example after the
original control database was lost) also loads inactive. Deployment
authority is bound to the physical database that installed it, so a logical
reload into another database, another cluster or the same database name
(`DROP DATABASE`/`CREATE DATABASE` or `pg_restore --clean`) reports
`"active": false` under the original incarnation. Surviving runners and any
process using the original incarnation are refused there: attach, claim,
renewal, completion and worker registration all fail without writing. Because
the copy still stores the original active flag and live attempts, validation
and activation refuse until you fence it explicitly:

```sh
rflow recovery-status --postgres            # active: false, original incarnation
rflow recovery-deactivate --postgres --expect-incarnation "$old"
rflow recovery-validate --postgres --expect-incarnation "$old"
rflow recovery-activate --postgres --expect-incarnation "$old"
```

Deactivation holds each copied live attempt; activation then installs a fresh
incarnation bound to this database. A physical clone (base backup, PITR,
storage snapshot or promoted replica) keeps the physical identity and is not
detected; fence its source and treat it like an active source. Leave the
original database inactive. Stop before activation for the passive routes
below.

For the unconfigured scalar route, deactivation turns a live admitted attempt
into a durable hold. The body can still return after the copy activates; the
original worker cannot publish to the inactive source. The restored graph
retains the same held attempt and accepted receipts. An exact resume on the
new incarnation can run independent work without retrying the held body.
The installed check uses one private PostgreSQL server with temporary storage
and two databases. The server stays running during the live cutover:

```sh
python3 -EBs tests/installed/ordinary_recovery.py "$wheel" --postgres --live-source
```

This check does not establish physical stop or independent-host failover.

The public CLI opens the deployment selected by its DSN; it cannot submit
an old runner's worker identity or completion fence to the restored target.
On an execution-engine deployment, deactivation itself fences the runner:
its next write is refused and it stops with its body, without a result.

### Passive copy of settled PostgreSQL named JSON

This route takes one unconfigured stock producer with two required JSON v1
outputs and one or two scalar consumers, each bound to one exact producer
slot. The producer must have succeeded, and each consumer must have
succeeded or still be queued without a dispatch. Stop and
isolate the runner and old workers, then get the source identity with
`recovery-status` and deactivate it with `recovery-deactivate --postgres
--expect-incarnation "$old"`. Keep the original fenced. Dump and load the
inactive database as described above, then point `RUSTFLOW_POSTGRES_DSN`
at the quarantined **loaded copy**. Keep both exact local CAS objects
retained and immutable throughout staging and for subsequent validation.

```sh
rflow recovery-copy --postgres --expect-incarnation "$old" --artifact-root "$cas"
# Use the fresh incarnation from the copy report.
rflow recovery-status --postgres
rflow recovery-validate --postgres --expect-incarnation "$fresh" --artifact-root "$cas"
rflow inspect --postgres
```

Copy verifies both objects outside SQL, including any unused slot. It
rechecks the same closed graph, original producer receipt, each consumer's
exact slot binding and receipt, and the outbox entries under the deployment
lock before publishing the new inactive identity. The receipts and their
fences still identify the original incarnation. `recovery-status` and `inspect`
work with the original database, authoring files, and CAS offline. Missing,
corrupt, or invalid CAS entries, pending, failed, or held work, crossed
history, and a second rekey are refused. After an ambiguous copy
acknowledgement, inspect the loaded database's status before taking further
action. The staged copy admits no resume or external replay until it is
[activated](#activate-a-restored-cut) under its expected
incarnation.

### Passive validation of settled scalar cutoffs

An unconfigured, unlinked scalar PostgreSQL graph with an absolute task cutoff
can be deactivated, dumped and loaded for passive validation. Each task must
have a terminal accepted receipt, a cancellation before dispatch, or an
elapsed retained cutoff with no prior dispatch or receipt. Status,
deactivation and validation refuse live, held, queued or otherwise unresolved
work. A dispatched task does not become settled just because its cutoff passed.

On the source, run `rflow recovery-status --postgres`, then
`rflow recovery-deactivate --postgres --expect-incarnation "$old"` with the
reported incarnation. Use the offline `pg_dump` and `pg_restore` procedure
above. Point `RUSTFLOW_POSTGRES_DSN` at the isolated inactive copy and run:

```sh
rflow recovery-validate --postgres --expect-incarnation "$old"
rflow inspect --postgres
```

Validation checks the original authority, attempts, cutoff and acceptance
times, and exact retained receipts. No Python source or artifact root is
needed. A never-dispatched task is classified from its cutoff at the captured
database time; verification creates no attempt or receipt and says nothing
about external effects. The original incarnation stays inactive.
`recovery-activate` refuses this route: the persisted cutoff remains absolute,
and a different server clock must not make expired work runnable again.

### Passive validation of configured PostgreSQL JSON

This option is for stock built-in JSON v1 on a dedicated Unix-socket
PostgreSQL database with its exact same-host CAS. Stop the runner first.
Each invocation must have a terminal accepted receipt, a native
cancellation before dispatch (epoch zero, with no attempt or receipt), or
be queued and never dispatched. The same applies to an unconfigured managed
JSON graph. Live or unresolved attempts and waiting retries refuse.
A completed retry retains its schedule and both admitted fences.

On the **source**, use `rflow recovery-status --postgres` to get the original
incarnation, then `rflow recovery-deactivate --postgres --expect-incarnation
"$old"`. Both check settled metadata without the CAS. Use the same private
`pg_dump` and `pg_restore` process as above to load a separate empty,
quarantined database. With the DSN now set to the **loaded database**, run:

```sh
rflow recovery-status --postgres
rflow recovery-validate --postgres --expect-incarnation "$old" \
  --artifact-root /absolute/private/cas
rflow inspect --postgres
```

Validation checks the retained graph, retry history and receipts, and verifies exact
referenced JSON bytes. It does not require the Python source. Keep the CAS immutable and retained through validation. The dump does
not include CAS bytes, and a missing or corrupt object refuses validation.
The load keeps the original incarnation and remains inactive. Neither the
source nor the loaded copy can run more tasks until the copy is
[deliberately activated](#activate-a-restored-cut).

For SELECT-only validation of configured, linked, or named PostgreSQL JSON
copies, grant the reviewed login `CONNECT` to the copy, `USAGE` on
`flow_native_v1`, and `SELECT` on the native tables. This includes the empty
`preview_all_done` relation, which the validator reads to exclude tolerant
control graphs. Validation needs no native write grants.

### Passive validation of linked PostgreSQL JSON

This route covers an unconfigured built-in JSON linked target on a dedicated
Unix-socket database, including a target with one verified Python body repair.
Every selected task must have an accepted first-attempt receipt under the
original target incarnation. A terminal failed receipt is allowed if every
selected prerequisite succeeded and no selected task is left unresolved.
Queued, live, held, or cancelled work does not form a settled cut.

Stop the runner before fencing the target. With the **linked target** DSN
selected, run `rflow recovery-status --postgres` and then
`rflow recovery-deactivate --postgres --expect-incarnation "$old"` with its
reported incarnation. These commands check metadata without the CAS.
Dump and load that inactive target into an isolated empty database as above.
Point the DSN at the **loaded database**:

```sh
rflow recovery-validate --postgres --expect-incarnation "$old" \
  --artifact-root /absolute/private/cas
rflow inspect --postgres
```

Validation checks the sealed link, codec plan, original incarnation, and exact
accepted attempts. Keep the accepted target objects and the original objects
that the sealed named inputs identify as supplied DATA. An omitted
control-only producer needs its retained receipt, not its bytes. Historical
outputs replaced by new target tasks also need only their pinned metadata.
Required objects must match their recorded sizes and digests; a supplied input
does not prove a task read it.

This route also accepts the settled target of a
[stock named-slot consumer rerun](postgres-preview.md#recover-one-failed-named-slot-consumer).
The complete named producer bundle and original `input_read` receipt stay
distinct from the linked target's own receipt. Only the selected slot's
bytes are required. After validation, `rflow inspect` on the inactive copy
shows the retained lineage with the CAS offline. Keep the original **target**
incarnation when validating the offline load; this route does not use
`recovery-copy --postgres` to assign a fresh identity.

Neither the original parent database nor the original and repaired source files
are needed. The original target and its copy stay inactive.
`recovery-activate` refuses both, and recovery never dispatches work.
Unlinked unconfigured JSON, archive-enrolled databases, and shared storage
are outside this route.

## Copy and activate a scalar checkpoint cut

This route supports one scalar `checkpoint_v1` root authored in
Python or YAML. Its first attempt must
have ended in one retained checkpoint. The cut is either **settled**, with
the second attempt accepted, or **waiting**: the continuation has not been
dispatched yet, whether or not it is already due. A root that declared
[`loss_policy="retry_safe"`](resume-details.md#re-enter-a-checkpoint-after-losing-its-continuation)
may also have re-entered: each lost continuation stays in the cut as
`expired`. Such a cut is settled once a re-entry was accepted, and waiting
while the next re-entry, due after the lost lease, has not been dispatched.
Every other task must have an accepted receipt, have been cancelled before its first dispatch, or be
queued and never dispatched. Live, held or cancelled continuations, and
incomplete or damaged checkpoint histories, refuse. Graphs that actually used
a classified retry are outside this route.

Stop the runner. On the source, get the incarnation with `recovery-status`
and use it as `$old` for `recovery-deactivate`. A waiting cut can be fenced
like a settled one. For SQLite, copy from the inactive source into a fresh
target path:

```sh
rflow recovery-deactivate --db original.sqlite --expect-incarnation "$old"
rflow recovery-copy --db original.sqlite --target-db retained.sqlite \
  --expect-incarnation "$old"
# Set fresh to the incarnation returned by recovery-copy.
rflow recovery-validate --db retained.sqlite --expect-incarnation "$fresh"
rflow inspect --db retained.sqlite
```

For dedicated Unix-socket PostgreSQL, deactivate the source with `--postgres`,
then dump and load it into an empty, quarantined database as described above.
Set `RUSTFLOW_POSTGRES_DSN` to the **loaded copy** before staging it. In this
form, `recovery-copy` stages the existing load in place; it does not transfer
data or take a `--target-db` argument.

```sh
rflow recovery-copy --postgres --expect-incarnation "$old"
# Set fresh to the incarnation returned by recovery-copy.
rflow recovery-validate --postgres --expect-incarnation "$fresh"
rflow inspect --postgres
```

The copy report includes `source_incarnation` and the fresh inactive
`incarnation`. Read-only validation and inspection need no source, YAML
manifest or artifact store. Both attempts (or the ended
writer alone), the checkpoint and any receipt remain attributed to the original deployment. `resume` refuses the inactive
copy.

To continue a cut without an absolute cutoff, activate the staged copy
deliberately with `recovery-activate --expect-incarnation "$fresh"` (add
`--postgres`, or `--db retained.sqlite`). Activation records another new
incarnation. The ended writer keeps its original fence as history only: a
replayed end or a claim by any earlier worker is refused as stale. Continue
with `rflow resume` and the exact source and `--yaml` manifest when applicable. Once the continuation is due, a worker
registered under the new incarnation claims it as a fresh attempt and
re-enters the body once with the retained checkpoint; queued work then runs.
After a lost continuation, the fresh attempt takes the next epoch; the lost
fence stays expired and can never publish.
A settled cut has nothing left to run. An activated copy can be fenced and
[restored again](#restore-an-activated-copy-again) without staging.

A cut with an absolute `deadline_at_ms` stays passive: restore never renews an
absolute cutoff, so `recovery-activate` refuses it and changes nothing.
Continue such a waiting cut on the original database instead. An accepted
continuation establishes a native outcome; it does not attest that an
external operation finished or that a prior process stopped.

## Activate a restored cut

A restored cut can be activated deliberately to run its queued work. This
covers unconfigured managed JSON, configured scalar graphs, configured JSON,
trusted pickle v1 and packaged custom codec graphs, and stock named-output
graphs, configured or not, on SQLite and dedicated Unix-socket PostgreSQL
(including objects in a versioned S3 bucket). Scalar checkpoint cuts without
an absolute cutoff follow [their own section](#copy-and-activate-a-scalar-checkpoint-cut). Every task must be accepted,
cancelled before dispatch, or queued and never dispatched, as described in
the passive sections above. First fence the source, copy or load it, and
validate the inactive copy with the original object store:

```sh
# SQLite: the copy keeps the original inactive incarnation.
rflow recovery-activate --db retained.sqlite --expect-incarnation "$old" \
  --artifact-root /absolute/private/cas
# PostgreSQL configured or managed objects: the DSN selects the loaded database.
rflow recovery-activate --postgres --expect-incarnation "$old" \
  --artifact-root /absolute/private/cas
# PostgreSQL unconfigured named JSON: activate the staged recovery-copy.
rflow recovery-activate --postgres --expect-incarnation "$fresh" \
  --artifact-root /absolute/private/cas
rflow recovery-status --db retained.sqlite   # or --postgres
```

A configured scalar graph has no managed objects; omit `--artifact-root`.
Recovery verifies pickle and custom codec objects by digest only. It never
decodes them or imports the codec package; `rflow resume` checks the pinned
codec origin before it decodes anything.

Under the deployment lock, activation rechecks the retained history and
verifies every accepted object reference by its digest, including unselected
named slots. It then records a new, never-used incarnation in the deployment
history and returns it. A missing or corrupt object, an active database, or a
wrong expected incarnation refuses and changes nothing. Repeating activation
refuses because the expected incarnation is no longer current.

Activation keeps the namespace, plan, receipts, object references and retry
history. Each historical attempt and worker registration stays
attributed to the incarnation that admitted it. Old workers do not regain
authority: their registrations are history only, and a claim or completion
under an earlier incarnation is refused as stale. Keep old runners stopped and
isolated anyway; activation does not prove that a previous process has exited.

Continue with `rflow resume` and the exact source, `--yaml` manifest when
applicable, and the same `--artifact-root` or `--object-store`. Only the queued tasks run. They read the retained
accepted objects and register new workers under the fresh incarnation.
Accepted producers do not run again, and the source database stays fenced.

### Restore an activated copy again

An activated copy is a source. Fence it with `recovery-deactivate`
under its current incarnation, then copy (SQLite) or dump and load
(PostgreSQL) it as above. The new copy is inactive under that same
incarnation. Validate and activate it with that incarnation; do not stage a
PostgreSQL named copy again. Validation reads the history across every
recorded incarnation, with each attempt and worker attributed to the one that
admitted it. Activation records yet another fresh incarnation, and `resume`
runs only work that was never dispatched.

### Restore objects held in a versioned S3 bucket

For a PostgreSQL run that used `--object-store`, the accepted references pin
exact bucket versions instead of local CAS blobs. Deactivate, dump and load the
database as above, then pass the run's store configuration instead of an
artifact root:

```sh
rflow recovery-validate --postgres --expect-incarnation "$old" \
  --object-store /absolute/private/object-store.json
rflow recovery-activate --postgres --expect-incarnation "$old" \
  --object-store /absolute/private/object-store.json
rflow resume dag.py --postgres --object-store /absolute/private/object-store.json
```

Validation and activation read every retained reference at its exact pinned
version and check its length and digest. A bucket without that version, an
unreachable or denied store, an artifact root instead of the store, or no store
at all refuses and changes nothing. Keep bucket versioning enabled and do not
delete the referenced versions during recovery. The SDK equivalents take
`object_store=PATH` on `recovery_validate` and `recovery_activate`.

### Routes that stay passive

These copies validate retained history but refuse `recovery-activate`:

- **Scalar cutoff graphs** (PostgreSQL). A settled cut has no runnable work:
  each task is accepted, cancelled before dispatch, or past its absolute
  cutoff. An absolute deadline is never renewed by a restart or restore, so
  expired work must not become runnable on another server's clock.
- **Scalar checkpoints with an absolute cutoff.** Settled or waiting, these
  copies validate but do not activate, for the same reason as scalar cutoff
  graphs.
- **Linked JSON targets.** This route accepts only fully settled cuts, so
  there is nothing left to run. A linked target with queued work has no
  restore route; continue it on the original database.
- **Ordered sensor copies, owner-attested capture, manual orders polls and
  campaign copies.** Their copies retain capture cursors, consumption
  reservations, recovery holds or owner attestations. A copy must not
  advance or resolve those under a new identity, so these copies are for
  inspection and validation only.

## Artifacts and continuation

When the run opted in to local bytes, add `--artifact-root /absolute/private/cas`
to `recovery-copy`, `recovery-validate` and `recovery-activate` as applicable.
Provide the trusted, persistent managed namespace with the exact referenced
bytes, and do not modify or collect from it during recovery. The database copy
does not copy the artifact store. A missing or corrupt required object prevents
activation; recovery does not run a producer or substitute new bytes.

Activation revalidates the inactive history and returns a fresh incarnation.
It preserves accepted receipts and existing holds, and fences outstanding
attempts rather than granting them again. Inspect the activated destination
before continuing. Use the exact DAG source with `rflow resume`, or
`rflow resume-linked` with any exact repair source pinned by the linked target.
Reuse the artifact root when applicable. If an operation returns no usable
acknowledgement, check `recovery-status` on the affected database before deciding
what to do; do not automatically retry activation.

SDK methods use the same operations: `recovery_status`, `recovery_deactivate`,
`recovery_copy`, `recovery_validate` and `recovery_activate` in `rflow.local`.

## Verify an installed wheel

Run both journeys with the CPython version matching the wheel:

```sh
python3 -B tests/installed/ordinary_recovery.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_recovery.py /absolute/path/to/preview.whl --postgres
python3 -B tests/installed/ordinary_objects.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_postgres_linked_json_recovery.py /absolute/path/to/preview.whl --image postgres:16.4
python3 -B tests/installed/ordinary_postgres_named_recovery.py /absolute/path/to/preview.whl --image postgres:16.4
python3 -B tests/installed/ordinary_restore_activation.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_restore_activation.py /absolute/path/to/preview.whl --postgres --image postgres:16.4
python3 -B tests/installed/ordinary_restore_activation.py /absolute/path/to/preview.whl --postgres --s3 --image postgres:16.4
python3 -B tests/installed/ordinary_deferral.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_checkpoint_restore.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_checkpoint_restore.py /absolute/path/to/preview.whl --postgres --image postgres:16.4
python3 -B tests/installed/ordinary_postgres_deferral.py /absolute/path/to/preview.whl --image postgres:16.4
python3 -B tests/installed/ordinary_renewal.py /absolute/path/to/preview.whl --retry-safe-loss
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --paused-worker
python3 -B tests/installed/ordinary_fault_boundaries.py /absolute/path/to/preview.whl --paused-worker --postgres
```

The restore-activation journey restores execution-engine cuts and also
restores every activated copy a second time; new attempts belong to workers
of the fresh incarnation. The `--s3` lanes need Docker with the cached MinIO
image.

The checkpoint restore journey restores a cut whose continuation is still
waiting, activates it and checks that the continuation runs once on a worker
of the new incarnation. It accepts the same `--stale-fence-probe`, and also
checks that a waiting cut with an absolute cutoff stays passive.

The paused-worker lane stops the installed native coordinator with `SIGSTOP`
while its body runs and lets the claim expire. A second `rflow resume` then
holds the attempt by default or, for `retry_safe`, accepts a fresh attempt.
After `SIGCONT`, the original returns and its body produces its own value. The
runner exits `2` and changes no state. Its old result is not accepted, and the
current hold or replacement result stays as it was.

The PostgreSQL journey uses a disposable socket-only server with persistent
container storage. It abruptly stops and reopens that server after loading the
inactive copy. This exercises process-loss recovery, not storage-device loss
or failover to another host.
The configured and linked PostgreSQL JSON fixtures use disposable servers to
verify passive loads, including validation under a SELECT-only SQL role.
