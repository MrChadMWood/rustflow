# Configure local task placement

The installed Linux ordinary preview supports configured **scalar/control** DAGs
on SQLite and [local PostgreSQL 16](postgres-preview.md). Give the trusted local
runner a JSON file with named groups, per-profile selectors, hard routes to
logical worker slots and capability requirements for individual tasks. For a DAG
with `extract` and `load`:

```json
{
  "groups": {
    "imports": {"tasks": ["extract"], "children": ["destination"]},
    "destination": {"tasks": ["load"]}
  },
  "group_routes": {"destination": ["loader"]},
  "requires": {"load": ["warehouse"]},
  "profiles": {
    "reader": {"allow": {"groups": [{"name": "imports", "scope": "direct"}]}},
    "loader": {
      "capabilities": ["warehouse"],
      "allow": {"groups": [{"name": "imports", "scope": "recursive"}]},
      "exclude": {"tasks": ["extract"]}
    }
  }
}
```

```sh
flow run dag.py --db run.sqlite --placement placement.json
flow inspect --db run.sqlite
flow resume dag.py --db run.sqlite --placement revised.json
```

For PostgreSQL use `--postgres` in place of `--db run.sqlite` and keep the DSN
on the same trusted local Unix socket and database. In the SDK pass the same
configuration as a dictionary: `flow_sdk.run("dag.py", "run.sqlite",
placement=config)` or `flow_sdk.resume("dag.py", "run.sqlite", placement=config)`.
The configuration chooses the local workers; do not combine it with `--workers`.
Both local backends can also use these rules with a
[Python built-in JSON object graph](local-preview.md#place-a-python-json-object-graph),
trusted pickle v1 handoff, or a packaged custom codec with a pinned installed
origin. On dedicated PostgreSQL, the same placed object graph can also use
[owned domains](postgres-preview.md#own-fixed-scheduling-domains).
Local SQLite and dedicated Unix-socket PostgreSQL also support placement on a fresh
[stock named-output graph](local-preview.md#pass-one-slot-from-two-named-outputs-on-sqlite)
with two required JSON v1 slots and one or two scalar consumers. If two
consumers are present, they select distinct slots. Use a private local artifact
root; mixed named codecs, shared workers, and versioned S3 are outside this route.

- A route applies recursively to its group and names alternative slots. Tasks
  without a route may use any compatible slot. Groups route tasks, not assets.
  When several groups route one task differently, the configuration is
  refused with every contradiction listed (task, groups and their slots); the
  routes are never unioned. Resolve the overlap explicitly with
  `"task_routes": {"load": ["loader"]}`: a task route takes precedence over
  every inherited group route. Identical inherited routes coalesce. Unknown
  group or task references and group cycles are refused with the offending
  name.
- Set `"strict_routes": true` to require explicit coverage: every task needs a
  task or group route, and the refusal lists each task without one. Without
  it, unrouted tasks use shared mode.
- Each profile's `allow` and `exclude` is an object with optional `tasks` (task
  names) and `groups` (objects with a group `name` and an explicit `scope`).
  `"direct"` selects only that group's own tasks; `"recursive"` also includes
  all descendants. The allowed set is the union of explicit tasks and selected
  groups, with duplicates collapsed. Exclusions use the same syntax and take
  precedence over every allow entry. Omit `allow` to allow all supported tasks;
  `"allow": {}` allows none. Omit `exclude` to exclude nothing.
- A profile's optional `supported` object maps executable task names to exact
  `sha256:…` definition digests. For these ordinary DAGs, use the
  `plan_revision` reported by `flow explain` (start with an omitted
  `supported` field). Omit `supported` to use every exact definition in the
  validated DAG; `"supported": {}` declares no support. Unknown task names
  and malformed digests are rejected. A well-formed but different digest,
  including a pin from an earlier DAG revision, does not match. The runner
  still launches workers from the validated source: a declaration only
  narrows support and does not install code or verify another environment.
  Explicit declarations are not supported with owned domains.
- Executable support, allow/exclude, hard routes and **all** required
  capability labels must match. Neither group inclusion nor preference can
  make an unsupported revision eligible. Capabilities are trusted deployment
  declarations, not credentials or enforced isolation. Do not put secrets in
  the file.
- For object graphs with an `--artifact-root`, the runner also derives each
  task's object requirements from the exact graph: `artifact:managed` for a
  task that writes or reads a managed object, `decoder:json-v1`,
  `decoder:pickle-v1` or `decoder:custom.<module>-v<version>` for each object
  input it decodes, and `project:sha256:…` (the pinned installed wheel origin)
  for each custom codec it encodes or decodes. These labels are part of the
  task's retained binding. Do not write them in `requires` or `capabilities`;
  such a configuration is invalid. A profile provides every derived label of
  the validated graph unless it lists `object_access`, which can only withhold
  facts: for example `"object_access": ["artifact:managed"]` describes a slot
  that may produce objects but must not decode them. Listing a label the graph
  does not require is invalid. A withheld label shows as `missing_capability`
  in `discover-placement` and `inspect-placement`; the slot takes no attempt
  for that task and keeps running its compatible work. The project label is
  also measured per online slot: before registration the runner pins each
  custom codec module in the slot's own interpreter (without importing it),
  and a slot whose environment has a different version of the codec package,
  or none, does not provide that `project:sha256:…` label. It is explained as
  `missing_capability` and takes no attempt for the codec's producer or
  consumers, while its other work runs. Derived labels otherwise describe the
  declared codec and artifact setup; they do not verify that a worker can
  import a pickle's classes. Pin an interpreter series with `runtime` (below)
  when a trusted pickle depends on one.
- A profile is online for this command unless it has `"online": false`. At most
  two profiles may be online; a configuration can list up to 32 total. Before
  opening a database for the command, the runner checks the complete DAG. If no
  configured profile can execute a task, it reports **impossible configuration**;
  if only offline profiles could execute it, it refuses by default with
  **offline capacity**.
  This is a check against the proposed local cohort, not a persistent heartbeat
  or distributed liveness service.

## Run ordinary tasks and control operations without asset ownership

Use the stock Linux preview wheel in a private virtual environment. Run these
routes in their own workspaces with the original plans and pins. Ordinary
placement selects executable **tasks**. An asset version used by a check or a
delivery identifies the evidence to verify; it never selects a worker.

### Run a DAG with no asset declarations

From the repository root, copy the installed check's rendezvous DAG into a fresh
private directory (`$workspace`) with the wheel's venv active. The first two
tasks need two compatible local workers; the third receives their ordinary
results by task name:

```sh
cp tests/installed/fixtures/overlap.py "$workspace/dag.py"
(
  cd "$workspace"
  flow run dag.py --db run.sqlite --workers 2
  flow inspect --db run.sqlite
)
```

Expect `flag = false`, `empty = null`, and `combine = 42`, all succeeded.
Omit `--placement` for this shared default. If you configure placement for an
ordinary DAG, a slot still needs the task's exact executable support and every
required capability, even when the task has no hard route.

### Materialize several assets as one placed executable unit (WP04)

A non-subsettable producer that declares several assets is **one** task
invocation. Placement applies to that whole executable unit: the outputs have
no routes, selectors or worker policies of their own. Pass the same placement
file to `flow materialize` for one standalone all-required producer with an
artifact store, on SQLite or dedicated Unix-socket PostgreSQL:

```sh
flow materialize dag.py --db run.sqlite --artifact-root "$cas" --placement placement.json
```

In the SDK use `flow_sdk.local.materialize("dag.py", "run.sqlite",
artifact_root=cas, placement=config)`. The producer's derived requirement is
`artifact:managed`, because it writes every output through the managed local
artifact store; withhold it with `"object_access": []` like any derived label.
Authored `requires`, routes, groups, `supported` and `prefer` apply as for
`flow run`. Omit `expected_revision`, `retain_offline` and `domains`; selection
(`--asset`), `--completed-empty`, `--empty-asset`, `--yaml`, `semantic_yield`,
prerequisites and followers are refused with placement.

Impossible and offline-only configurations are refused before a database or
artifact store is touched. Otherwise the create-only transaction binds the
producer to revision 1 of the policy and registers the online slots. Each
incompatible online slot then offers the native claim and is refused with its
hard reasons, consuming no attempt or reservation; one compatible slot (a
preferred one first) claims the whole invocation, and native acceptance
publishes every output atomically, exactly as without placement. A partial or
failed bundle publishes none of them.

A producer of two to four assets may also declare the one fixed
[staging retry](local-preview.md#retry-one-classified-staging-failure). The
retried attempt is claimed by the same admitted slot under revision 1, with a
new fence and the original reservation; it is not a placement replacement.

The report is the usual materialization report plus `placement`:
`placement_revision`, the exact `invocation` and one `workers` row per profile
with `worker`, `online`, `compatible`, `reasons`, `admitted` and, for online
slots, `worker_incarnation`. `inspect-materialization` is unchanged. On SQLite,
`flow inspect-placement RUN REVISION TASK WORKER_INCARNATION --db run.sqlite`
(with `--attempt-epoch 1` for the admitted slot) reads the retained explanation
for those selectors. There is no placement replacement or resume for this
create-only database. Check this route with an exact wheel:

```sh
python3 -B tests/installed/ordinary_placed_materialization.py "$wheel"
python3 -B tests/installed/ordinary_placed_materialization.py "$wheel" --postgres --image postgres:16.4
```

### Evaluate a check against an exact accepted version

Use an owner-approved UTF-8 text check on one accepted
[scheduled orders landing](local-preview.md#schedule-one-nonempty-orders-batch)
in a source-only Linux SQLite workspace. Keep the original producer commit,
materialization ID, and a stable evaluation commit. Read the prospective
subject using the exact selectors:

```sh
flow catalog check-sqlite "$db" "$subject_commit" "$materialization_id" "$evaluation_commit"
```

Provision the single owner-private `.check/reference.json` beside the wheel's
bundled `flow_sdk/_bin/flow-local` (directory mode `0700`, file mode `0600`).
Use `version: 1`, the selected `name`, your `owner_uid`, absolute `native_db`
and `artifact_root`, and the independent `evaluation_commit`. Copy the point
read's `stock_capture.asset` and `stock_capture.producer` into `asset` and
`producer`, and its exact `subject` into `subject`. Supply the owner's text
predicate in `definition` and a distinct diagnostic output declaration in
`report_output`. The complete reference is in
`crates/flow-cli/tests/schedule_operator/installed_public_batch_capture.rs`
under the installed named-check fixture. Set the expected text independently
of the captured bytes.

```sh
flow check evaluate "$name"
flow catalog check-sqlite "$db" "$subject_commit" "$materialization_id" "$evaluation_commit"
```

The stock native evaluator verifies the pinned CAS bytes before taking one
hold-only claim on the approved evaluation. Read the version's verdict
separately from its evaluation receipt: `PASS` and `FAIL` are verdicts; a
missing subject artifact yields no new verdict. Replay of the accepted
evaluation returns its original receipt without reading the CAS. The command
does not accept an ad hoc subject or verdict override. A verdict for the
original version does not apply to a correction.

### Evaluate a sensor or schedule explicitly

- For a [local Python sensor](local-sensor-evaluation.md), use the wheel's
  bundled `flow-local` and its matching venv Python. Run `flow-local sensor
  evaluate EVALUATION_PROFILE --python VENV_PYTHON` against the owner-prepared
  SQLite store. Its native claim is for the selected evaluator; acceptance
  advances the cursor and retains request keys and exact target cuts. Then use
  `flow-local sensor dispatch DISPATCH_PROFILE --python VENV_PYTHON` for the
  original key and prepared scalar callable. Evaluation alone does not run
  the target. A crossed target is refused; exact dispatch replay returns the
  original ordinary task result.
- For [one ordinary daily task](local-preview.md#run-an-ordinary-daily-task),
  install the approved scalar root with `flow schedule provision-task PROFILE`.
  To evaluate without admitting a task, pin the provisioned `definition`,
  `inputs`, and `output_contract`, and run `flow schedule wake-once PROFILE
  --evaluate-only` with a fresh private handoff directory. Use `flow schedule
  resolve PROFILE` on that same profile after a lost wake reply. The evaluation
  can be retained while no target invocation exists and even while the plan
  and inputs are offline. With the original files available, use the
  [exact retained-day selection and launch](local-preview.md#backfill-exact-retained-daily-occurrences).
  The compatible ordinary Python worker runs the single selected root; the
  calendar evaluation itself is a native control command.

### Reconcile an original held delivery

For a supported [ordered PostgreSQL delivery to a local SQLite inbox](postgres-preview.md#deliver-a-stock-landing-to-the-fixed-local-inbox),
retain the delivery's plan, cut, target incarnation, and predecessor plan
when applicable. Use `flow capture ordered-status` or `ordered-recover` with
those same pins to identify the original held `fence.attempt` and
`hold_generation`. The authorized local operator runs `flow capture
ordered-reconcile` with both selectors and the original destination. RustFlow
checks the inbox's durable original confirmation before accepting
consumption under the original fence. Missing or crossed evidence leaves
the hold intact; exact accepted replay needs neither inbox nor CAS.

The same protected deliveries can be [placed](postgres-preview.md#place-the-ordered-destinations):
`flow capture ordered-placement` activates a revision for the fixed
`orders-merge` and `orders-inbox` tasks, and `ordered-deliver
--worker-incarnation` claims under it with the same hard checks as ordinary
placed tasks. A placement change or replacement worker never re-admits a
held delivery. A denied worker gets a `not_admitted` report with its
`placement_denial`. A request out of the scope's order is refused before any
write, with exit status 7 and a precise `ORDERED_*` code (see
[ordered refusals](postgres-preview.md#deliver-a-stock-landing-to-the-fixed-local-inbox)); neither
outcome is an unconfirmed delivery.

Reconciliation is an operator transition, with no new business-task claim
and no authority to repeat the effect. For an ordinary scheduled task's
unconfirmed launch, use `flow schedule resolve-task PROFILE EVALUATION_ID
REQUEST_KEY` on the exact original invocation. An inconclusive lookup or a
retained hold does not authorize relaunch.

### Check these installed routes (WP13)

From the product checkout use the wheel's matching Python ABI, an independently
verified wheel outside the checkout, a fresh venv, and a private already-created
scratch directory outside the checkout. The Rust fixtures below provision
private inputs and assert native readback; **the wheel's commands** execute the
workflow, check, and schedule. Use the cached PostgreSQL 16.4 Docker image for
the last phase; the fixture starts a disposable socket-only cluster.

```sh
# Set python, wheel and scratch to absolute paths; verify the wheel digest first.
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target" CARGO_BUILD_JOBS=2
"$python" -I -m venv "$scratch/venv"
"$scratch/venv/bin/python" -I -m pip --isolated --disable-pip-version-check \
  install --no-index --no-deps --no-cache-dir "$wheel"
export RF_M405_INSTALLED_FLOW="$scratch/venv/bin/flow"

"$python" -E -s -B tests/installed/local_preview.py "$wheel"
cargo test --offline --locked -j 2 -p flow-cli --test schedule_operator \
  installed_public_batch_capture::wheel_installed_scheduled_capture_named_check \
  -- --exact --ignored
"$python" -E -s -B tests/installed/ordinary_sensor_atomic.py "$wheel" --dispatch
cargo test --offline --locked -j 2 -p flow-cli --test schedule_operator \
  ordinary_catchup::wheel_installed_ordinary_daily_evaluation_only_replays_and_launches \
  -- --exact --ignored
"$python" -E -s -B tests/installed/ordinary_postgres_ordered_inbox.py \
  "$wheel" --image postgres:16.4 --reconcile
```

Expect a passing result for each phase, including exactly one test in each
direct Cargo invocation. The WP13 package covers stock local no-asset tasks,
one owner-pinned SQLite check, one explicit SQLite sensor target, one daily
SQLite evaluation and scalar launch, and exact held PostgreSQL inbox
reconciliation. General Python or multi-subject checks, arbitrary operator or
protected reconciliation, autonomous/shared trigger execution, and cross-host
worker/control placement are unqualified by these checks. These control routes
use their own prepared profiles or operator authority; they do not take the
ordinary DAG's `--placement` file.

## Configure preferences and manage workers

### Prefer an eligible local slot

Add a task-to-slot map such as `"prefer": {"extract": "reader"}` at the top
level of the placement file or SDK dictionary. Both names must be declared.
The runner tries the preferred slot first when it is online, hard-eligible
and idle. A peer can try while the preferred slot is considering or executing
another task, or has stopped. A hard-ineligible or offline preference is
ignored, not treated as a route or as compatible offline capacity.

Preference is local to the launched cohort. It does not change compatibility
reports, persist as native policy, grant a claim, or authorize replacing an
active attempt. The same native eligibility, readiness and fence checks apply
to every claim. Specify preferences again in a replacement configuration if
wanted. Nonempty preferences cannot be combined with owned domains.

For a stock named JSON fanout on local SQLite, `prefer` selects a slot for the
**consumer task**, not for an individual output of the producer. If the
preferred consumer slot lacks a required capability or is offline, only a
hard-eligible online worker can claim the consumer and receive its selected
object. The producer still accepts both output slots together. With no eligible
online consumer and `retain_offline` enabled, the consumer remains pending at
epoch zero. An exact replacement can then deliver the original selected slot
without rerunning the producer or changing the sibling's receipt.

### Pin a task runtime

Give a slot its own interpreter with an absolute `python` path (for example a
virtual environment's `bin/python` with this wheel installed); other online
slots use the runner's interpreter. Pin a task's runtime with a top-level
`runtime` entry, using any of `implementation`, `python` (`MAJOR.MINOR` or an
exact release) and `sdk`:

```json
{
  "runtime": {"load": {"python": "3.14"}},
  "profiles": {
    "py313": {"python": "/srv/flow/py313/bin/python"},
    "py314": {}
  }
}
```

Before registering the cohort, the runner runs each online slot's interpreter
once and retains its reported implementation, Python release, system, machine
and RustFlow SDK version with that fresh worker incarnation. `load` is then
eligible only for `py314`, and a claim by an incarnation whose retained runtime
does not match (or that has none) is refused before admission. `flow explain`,
`flow discover-placement` (both directions) and `flow inspect-placement` report
`interpreter_mismatch`, `implementation_mismatch`, `sdk_mismatch` or
`runtime_unobserved` with the required and observed values. When no measured
online slot satisfies a pin, the task is left to an eligible offline profile
(with `retain_offline`) or the run is refused before the store is written. An interpreter that cannot import this SDK refuses
the launch. The measurement is local and trusted, not attestation: replacing
an environment in place is not detected, so restart the run after changing one.
Owned domains and grouped materialization do not accept `runtime` or `python`.

### Retain work for offline profiles

For a fresh ordinary Python or YAML DAG with scalar outputs or supported
object handoff, set `"retain_offline": true` at the top level of the placement
file (or `"retain_offline": True` in the SDK dictionary). This works on SQLite
and the dedicated local PostgreSQL socket, including trusted pickle and
packaged custom codecs.
For objects, supply a private local `--artifact-root` (`artifact_root` in the
SDK). Checkpoints and assets are
outside this option. A task must still have a compatible configured profile;
impossible placement is refused before creating the store.

For example, in the placement above, set `profiles.loader.online` to `false`
and add `"retain_offline": true`. The run retains both tasks, starts only the
reader, and runs `extract` if its inputs are ready. `load` stays `pending`
without an attempt. The command returns the incomplete report with exit status
1 (`LocalRunIncomplete.report` in the SDK). An entirely offline compatible
cohort retains the run without registering any workers.

To run the pending task, use the exact source and a complete replacement file
with `expected_revision` from `flow inspect` and compatible **online** coverage
for every task. For the example, put `loader` online or route the destination
group to a compatible online replacement. No `retain_offline` flag is needed.
Resume uses the existing policy revision check and retains prior receipts.
An object consumer receives the original accepted value
from the same artifact root; missing or corrupt required bytes refuse
replacement before the consumer runs. `flow discover-placement` can show why
the retained task has compatible offline capacity even when the placement
file is unavailable.

On **local SQLite or dedicated local PostgreSQL over a Unix socket**, an exact
configured ordinary scalar resume can also use
`"retain_offline": true` when changing group membership, routes or profile
capabilities leaves a queued task with only compatible offline profiles.
The revised policy governs new claims immediately. A queued task with no
eligible online profile stays pending without an attempt (epoch zero if never
admitted), while an active attempt can complete on its original fence.
Use the new revision for the next exact replacement; accepted producers do
not rerun. An impossible policy, stale `expected_revision`, or a change to the
original per-task `requires` is refused without installing a policy or
dispatching work. This resume option does not cover shared deployments, owned
task domains, general object handoffs, checkpoints, mapped runs, or assets.

For a stock named JSON graph on **local SQLite**, give the producer and sibling an online
route and the other consumer a compatible offline route. The producer can
accept both slots and the online sibling can finish while the offline consumer
remains pending at epoch zero. To revise group routes or profile capabilities
without starting the pending consumer, use the exact source (and YAML, if
used), the original artifact root, and a complete replacement policy with the
inspected `expected_revision` and `"retain_offline": true`. Keep the original
`requires` and at least one compatible offline profile. The command installs a
new policy revision and returns exit status 1 while the consumer is still
pending. The producer's accepted bundle and the sibling's receipt do not
change. This offline-only named policy update is not supported on PostgreSQL.

To start the pending consumer, resume again using the new `expected_revision`
and a compatible online profile. Preference cannot override a hard route or
capability requirement. If its selected object is
missing, [restore just that slot from an exact backup](ordinary-rerun.md#restore-one-named-output-slot)
before replacement. Repair works with the source and placement file offline
and leaves the consumer pending. At admission it resolves only its pinned slot
from the original producer receipt. A missing or corrupt selected slot produces
a terminal `input_read` failure before the body. Later repair and replacement
preserve that failure, the producer bundle, and the sibling's
receipt. The configured named graph supports
[passive recovery](ordinary-recovery.md#passive-recovery-of-configured-named-json)
after all tasks succeed, or when one fanout consumer was cancelled before
dispatch and the producer and independent sibling succeeded.
Linked rerun remains outside this route.
To abandon the pending consumer, use
[source-free pre-dispatch cancellation](ordinary-cancel.md#configured-stock-named-json-consumers).

### Explain a proposed placement before launch

For an ordinary scalar Python or YAML DAG, query a proposed fresh configuration
in either direction (add `--yaml dag.yaml` for YAML):

```sh
flow explain dag.py --placement placement.json --task transform
flow explain dag.py --placement placement.json --worker local_worker
```

The command and `flow_sdk.local.explain()` return versioned JSON with the exact
plan revision and matching task/profile pairs. A pair has `compatible`, the
profile's declared `online` flag, and hard-policy `reasons`, such as
`unsupported_revision`, `outside_allow_list`, `explicitly_excluded`, `slot_mismatch` or
`missing_capability`. Group members remain visible even when other constraints
make them incompatible. An offline but compatible profile is not a routing
conflict. The query also works when no profile could run a task.

Contradictory routes, missing strict coverage and invalid group references
are refused by the query with the same explanation that `flow run` gives. With
owned `domains`, a domain whose members have no common hard-eligible profile
(online or offline) is refused as **impossible configuration**, listing each
profile and the members it cannot run; a named owner slot outside the common
set lists its missing members and the profiles that could own the domain. A
compatible offline owner is valid and leaves the domain queued. These
refusals happen before a database is opened.

Use the same fresh placement configuration you would provide to `flow run`
on SQLite or local PostgreSQL, without `expected_revision`. The query does
not open a database, import task source, start a worker, measure liveness or
grant admission. Executable definitions are derived from the supplied DAG,
just as at local launch; this does not compare external worker installations.
Artifact, object and asset tasks, `all_done`, absolute deadlines and extended
retry policies are outside this query's scope.

### Discover retained placement selectors

Pass the ordinary task name and the existing configured store:

```sh
flow discover-placement load --db run.sqlite
```

Use `--postgres` for the trusted local PostgreSQL socket. The versioned JSON
reports `invocation.run`, `invocation.revision`, `invocation.task`, and the
executable `definition`. `placement_revision` is the policy head at that
snapshot. The response distinguishes registered workers from offline declarations:

- `current_workers` lists the head's registered incarnations and logical slots.
  `compatible_registered_workers` lists the incarnation IDs from that list
  that satisfy the task's retained hard placement rules, and
  `registered_workers` explains every one of them with `compatible` and the
  hard-policy `reasons` that exclude the others.
- `offline_profiles` lists declared offline slots (`worker_slot`), with a
  `compatible` flag and the same hard-policy `reasons` used by `flow explain`.
  These slots have no registered incarnation under that policy.

For a `pending` task (see `flow inspect`), an empty
`compatible_registered_workers` list and a compatible offline profile indicate
that the installed policy has compatible capacity declared offline. If neither
list shows a compatible member, the retained policy has no recorded compatible
capacity. These fields describe the selected policy revision; they do not
report process liveness or whether the task is ready to dispatch.

`attempts` lists that task's admissions in epoch order, each with an
`attempt` ID, `attempt_epoch`, original `placement_revision`, `worker_slot` and
`worker_incarnation`. A task that has never been admitted has an empty list.
Replacement may change the incarnation while keeping the logical slot; each
attempt keeps the identity it was admitted with. Offline profiles shown by
discovery come from the current revision.

To ask the other direction, which retained tasks one registered worker can
execute, pass its incarnation:

```sh
flow discover-placement --worker "$WORKER_INCARNATION" --db run.sqlite
```

The versioned JSON has `worker_incarnation`, `worker_slot`, the current
`placement_revision`, `accepted` (whether the current policy accepts this
incarnation for new claims) and one `tasks` row per retained task in name
order with the exact `invocation`, `definition` and this worker's own
`attempts` (`attempt`, `attempt_epoch`, original `placement_revision`). For an
accepted worker each row also has `compatible` and `reasons`. A replaced
incarnation reports `accepted: false` and only its own admissions. All rows
come from one read-only snapshot. An unregistered incarnation fails without a
report. The SDK call is `flow_sdk.local.discover_worker_placement()`.

### Inspect the current policy after launch

Take `RUN`, `REVISION` and the task from `invocation`, and
`WORKER_INCARNATION` from one entry in `current_workers`:

```sh
flow inspect-placement "$RUN" "$REVISION" load "$WORKER_INCARNATION" --db run.sqlite
```

The versioned JSON contains the selected invocation, worker slot and
incarnation, definition digest, and current placement revision. `policy.status`
is `compatible`, `unconfigured`, or `denied`; a denial includes a code and,
for an incompatible pair, the hard-policy reasons. A worker registered in the
deployment but removed by replacement reports `worker_not_accepted`. A missing
registration or invocation fails without returning a compatibility report.

### Inspect an earlier attempt after replacement

Give the same exact identifiers and the attempt's epoch. Use the worker
incarnation retained by that attempt, even if the current policy excludes it:

```sh
flow inspect-placement "$RUN" "$REVISION" load "$ORIGINAL_WORKER" \
  --attempt-epoch "$ATTEMPT_EPOCH" --db run.sqlite
```

The historical response includes `attempt_epoch` and the placement revision
recorded on that attempt. A different worker, an absent epoch, or an attempt
admitted without configured placement returns no report. Take
`ORIGINAL_WORKER` and `ATTEMPT_EPOCH` from the same `attempts` entry.

Discovery and inspection need no task source, placement JSON, artifacts, or
running worker. Each opens its own read-only snapshot, so a later current-policy
inspection can see a newer replacement. The retained deployment must be active
in the store; these reads do not activate it. Inspection reports recorded
policy and, separately, `runtime` (`not_required`, `match` or `mismatch` with
`required` and `reasons`) plus the incarnation's retained `observed_runtime`.
Neither command grants dispatch authority.

The equivalent Python SDK calls are `flow_sdk.local.discover_placement()` and
`flow_sdk.local.inspect_placement()`. For example, to explain a selected
historical admission:

```python
from flow_sdk.local import discover_placement, inspect_placement

found = discover_placement("load", db="run.sqlite")
for attempt in found["attempts"]:
    explanation = inspect_placement(
        **found["invocation"], db="run.sqlite",
        worker_incarnation=attempt["worker_incarnation"],
        attempt_epoch=attempt["attempt_epoch"],
    )
```

For PostgreSQL, pass `postgres=True` instead of `db`.

### Activate placement

Run installs revision 1 on a fresh store. To reopen or edit policy, include the
last inspected `placement_revision` as `"expected_revision"` in the replacement
configuration. Use the exact original source and per-task capability requirements.
Groups, routes and profiles (including their executable support) can change.
Changing group membership does not
require rewriting profiles that select those groups. A successful replacement
installs a new revision and fresh worker incarnations atomically. New claims
use the new membership; old incarnations stop admitting new work. Already
admitted attempts keep their existing fences, and accepted outcomes and holds
are not reset. If activation is not confirmed, inspect the store before
choosing whether to try again.

A claim racing an activation is ordered by the store: each claim validates
against exactly one revision, the one active when its transaction acquires
the placement authority, and records it on the attempt. If the activation
committed first, the claim uses the new routes and roster, so a worker the new
revision excludes is never admitted afterwards. If the claim committed first,
the later activation does not revoke it; the attempt completes under its
recorded revision on its own fence. The source tree's
`docs/development/worker-policy.md` describes the full order and the
installed race check.

To restart a configured slot on the same local store, reuse its profile name
in the complete `flow resume --placement` configuration with the current
`expected_revision`. The name is a logical slot; even a same-name replacement
receives a fresh incarnation and claims only with the capabilities in its
newly accepted profile. A second `flow run` cannot take over an existing
configured run. Two replacements using the same expected revision cannot both
install a roster. Retained discovery lists the current accepted roster, and
historical attempt inspection still identifies its original incarnation and
policy. These commands do not detect whether a worker process is still alive.

A configured policy without routes is still shared mode. To add a worker while
a configured run executes, resume with a complete replacement that adds a
profile selecting the relevant groups (`"allow": {"groups": [...]}`); no route
or task list is needed. The new revision's workers claim queued work in those
groups at once, while the original runner finishes its admitted task on its
original fence and then exits incomplete (`1`), because its incarnations are
no longer accepted. An unconfigured run adds workers with plain
[`flow resume`](ordinary-resume.md#add-workers-to-a-running-dag).

### Move an ordered task group (WP08)

To move a group of ordered tasks to other workers, resume with a complete
replacement that routes the group (or a new group with the same members) to
the new slots. Wait for the replacement revision before relying on the move:
until it commits, the original incarnations may still admit ready work under
the earlier revision. The move does not reset the chain. Accepted tasks keep
their receipts and are not run again, an admitted task completes on its
original fence and revision, and the replacement admits each later task
once, with the exact accepted predecessor values as its inputs. Moving the
group back later re-runs nothing. Holds are equally preserved
(see [no-repeat recovery](#drain-a-slot-change-capabilities-or-revoke-one-task)).

Installed verification:
`python3 -B tests/installed/ordinary_ordered_reassignment.py WHEEL` (add
`--postgres` for PostgreSQL). For ordered capture scopes with an explicit
initial boundary on PostgreSQL, see
[placed ordered destinations](postgres-preview.md#place-the-ordered-destinations).

### Drain a slot, change capabilities or revoke one task

To drain a configured slot or withdraw a capability while its task is still
running, resume with the exact source and a complete replacement that marks
the slot `"online": false` (or removes the capability) and gives the remaining
work compatible online coverage. Use the inspected `expected_revision`. The
original runner may still be executing; the replacement installs the new
revision while it runs. From that commit on, every new claim, including a
consumer that becomes ready later, uses the new revision. The original
incarnations are no longer accepted (`inspect-placement` reports
`worker_not_accepted`) and admit nothing more. An already admitted task is not
revoked by the edit: it renews and completes on its original fence and
placement revision, and the replacement waits for its receipt instead of
claiming it again.

A policy edit never removes execution authority from an admitted task. To do
that, cancel it explicitly with [`flow cancel`](ordinary-cancel.md). An
admitted task becomes `held`; its original fence refuses the late result, so
the original runner exits `2` (on PostgreSQL its bounded report shows the hold),
and tasks that require it are `blocked`. Later policy revisions neither clear
the hold nor dispatch the task again. Cancellation does not stop the running
body or undo its effects.

### Pin a task to one slot and configure failover

A group route naming a single slot is a hard pin. If that slot is offline,
the task waits; another online worker that is idle and otherwise capable
cannot claim it (`slot_mismatch`). The waiting task has no attempt and stays at
epoch zero. A fresh run or resume that would leave pinned work with only
offline capacity is refused unless you set `"retain_offline": true`.

To provide failover, list alternative slots in the route, for example
`"group_routes": {"pinned_group": ["pin", "standby"]}`, or explicitly reroute
the group in a replacement policy. Failover is still subject to every hard
rule: a standby that lacks a required capability is denied
(`missing_capability`) and the task keeps waiting. Once an eligible standby is
online in an accepted revision, it claims the exact waiting invocation once.
Discovery and inspection report the offline pinned slot separately from
registered workers; neither reports process liveness. Placement never falls
back to an ineligible worker.

Configured scalar Python on SQLite supports
[one checkpoint-deferring root](ordinary-resume.md#resume-an-authored-checkpoint).
Replacement keeps the writer's placement revision, the exact checkpoint and
its wake. A due continuation claims under the current policy.

For placed JSON, replacement also verifies the retained codec map and
required queued input bytes, including inputs to tasks waiting to retry.
It checks that the observed task cut is still current before changing policy.
Missing or corrupt inputs refuse the change; the runner verifies the bytes
again when preparing dispatch. Replacement retains the exact retry
policy, failure history, and eligibility timestamp. New attempts use current
placement; an already admitted attempt can still record its classified failure
through its original fence. Configured PostgreSQL JSON supports only a single
fixed-delay retry; configured SQLite JSON also supports extended policies.
Settled SQLite JSON and trusted pickle placement support
[passive copy and validation](ordinary-recovery.md#passive-copy-of-configured-sqlite-objects);
a validated copy whose remaining tasks were never dispatched can be
[activated under a fresh incarnation](ordinary-recovery.md#activate-a-restored-json-object-cut)
and resumed with a replacement placement.
[Source-free per-task cancellation](ordinary-cancel.md#configured-built-in-json-tasks)
also applies to configured JSON on SQLite and dedicated local PostgreSQL;
replacement preserves the cancellation.
Other artifact modes, linked execution, activation of a copied configured
scalar run, and cross-host workers are outside configured placement.
A configured run cannot be resumed without a placement configuration.
[Ordinary unconfigured execution](ordinary-resume.md)
retains its existing behavior.

Installed verification: `python3 -B tests/installed/ordinary_placement.py
/absolute/path/to/preview.whl` (use `--postgres` for the local PostgreSQL fixture).
Use `--offline-update` for just the SQLite policy update with an active
attempt and a queued offline-only task.
Use `--definition-update` for the focused exact worker support, offline
distinction and original-fence replacement journey.
Use `--drain-failover` for the drain, capability update, explicit revocation,
hard pin and failover journeys on either backend.
For explicit task routes over overlapping groups, explained contradictory
routes, strict and owned-domain coverage, both retained query directions, a
cross-route dependency and two concurrent replacements racing on one revision
while a task is admitted, run
`python3 -B tests/installed/ordinary_placement_routes.py /absolute/path/to/preview.whl`
and again with `--postgres` (which adds the owned-domain refusal).
For repeated route moves racing real claims (one recorded revision per
claim, no double claim, no claim by a worker a committed activation excludes),
run `python3 -B tests/installed/ordinary_route_claim_race.py
/absolute/path/to/preview.whl` and again with `--postgres`, which also queues
an excluded worker's claim behind an activation.
For same-slot replacement, duplicate-launch refusal, and restart of a stopped
cohort, run `python3 -B tests/installed/ordinary_worker_registration.py
/absolute/path/to/preview.whl` with the wheel's matching CPython. Run again with
`--postgres` for the private Unix-socket PostgreSQL lane, which also pauses an
incumbent after reading a ready task and verifies that its stale claim cannot
admit work after same-slot replacement.
For derived object requirements, run
`python3 -B tests/installed/ordinary_object_capabilities.py /absolute/path/to/preview.whl`
(SQLite pickle decoder, artifact access and custom codec project) and again
with `--postgres` (JSON and pickle decoders, artifact access and the custom
codec project on a private PostgreSQL 16 server).
The SQLite JSON placement fixture is part of `tests/installed/ordinary_objects.py`;
the PostgreSQL fixture is part of `tests/installed/ordinary_postgres_json.py`.
For the focused stock SQLite named JSON preference, epoch-zero and exact
replacement cases, use the wheel's matching CPython:
`python3 -B tests/installed/ordinary_named_fanout.py /absolute/path/to/preview.whl --eligible-fallback`.
Run the SQLite retry composition with
`python3 -B tests/installed/ordinary_placed_json_retry.py /absolute/path/to/preview.whl`.
Run the PostgreSQL retry composition with
`python3 -B tests/installed/ordinary_postgres_placed_json_retry.py /absolute/path/to/preview.whl`.

### Check the whole configurable-worker story (R32-K)

`python3 -B tests/installed/ordinary_configurable_workers.py /absolute/path/to/preview.whl`
(add `--postgres` for the private Unix-socket PostgreSQL 16 lane) runs one
ordinary run through four placement revisions. Workers with distinct group
profiles run `extract` and `load`; a task that prefers the busy loader falls back
to the idle eligible extractor, never to the offline profile. Without any profile edit, `extract_more`
is then added to `ingestion`. During admitted claims, one local worker that
selects both groups replaces them, and `loaders` loses its capability. Finally
the logical `local` slot restarts. Admitted tasks complete on their original
fences and stale runners admit nothing. Accepted predecessors are consumed
exactly, and an explicit revocation hold blocks its successor. Nothing reruns.
The check also places one two-asset producer as a single invocation. On
PostgreSQL it refuses a shared task beside an owned domain with its explanation,
then hands the owned `load_tasks` domain to a restarted `loaders` slot while
`load` is still admitted. Workers are local slots on one host.
Shared/owned throughput is compared separately by
`tools/ordinary_placement_measurement.py` (see
`benchmarks/ordinary-placement-modes.md` in the source tree).
