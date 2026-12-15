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
[Python built-in JSON object graph](local-preview.md#place-a-python-json-object-graph).
Trusted pickle v1 handoff can also use placement on local SQLite.
Local SQLite and dedicated Unix-socket PostgreSQL also support placement on a fresh
[stock named-output graph](local-preview.md#pass-one-slot-from-two-named-outputs-on-sqlite)
with two required JSON v1 slots and one or two scalar consumers. If two
consumers are present, they select distinct slots. Use a private local artifact
root; mixed named codecs, shared workers, and versioned S3 are outside this route.

- A route applies recursively to its group and names alternative slots. Tasks
  without a route may use any compatible slot. Conflicting inherited routes,
  unknown references and cycles are rejected. Groups route tasks, not assets.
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
- A profile is online for this command unless it has `"online": false`. At most
  two profiles may be online; a configuration can list up to 32 total. Before
  opening a database for the command, the runner checks the complete DAG. If no
  configured profile can execute a task, it reports **impossible configuration**;
  if only offline profiles could execute it, it refuses by default with
  **offline capacity**.
  This is a check against the proposed local cohort, not a persistent heartbeat
  or distributed liveness service.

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

### Retain work for offline profiles

For a fresh ordinary Python or YAML DAG with scalar outputs or supported
object handoff, set `"retain_offline": true` at the top level of the placement
file (or `"retain_offline": True` in the SDK dictionary). This works on SQLite
and the dedicated local PostgreSQL socket, with pickle limited to SQLite.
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
  that satisfy the task's retained hard placement rules.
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
policy, with `runtime` still `unknown`. Neither command grants dispatch authority.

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
[passive copy and validation](ordinary-recovery.md#passive-copy-of-configured-sqlite-objects).
[Source-free per-task cancellation](ordinary-cancel.md#configured-built-in-json-tasks)
also applies to configured JSON on SQLite and dedicated local PostgreSQL;
replacement preserves the cancellation.
Other artifact modes, linked execution, activation of a copied configured
run, and cross-host workers are outside configured placement.
A configured run cannot be resumed without a placement configuration.
[Ordinary unconfigured execution](ordinary-resume.md)
retains its existing behavior.

Installed verification: `python3 -B tests/installed/ordinary_placement.py
/absolute/path/to/preview.whl` (use `--postgres` for the local PostgreSQL fixture).
Use `--offline-update` for just the SQLite policy update with an active
attempt and a queued offline-only task.
Use `--definition-update` for the focused exact worker support, offline
distinction and original-fence replacement journey.
The SQLite JSON placement fixture is part of `tests/installed/ordinary_objects.py`;
the PostgreSQL fixture is part of `tests/installed/ordinary_postgres_json.py`.
For the focused stock SQLite named JSON preference, epoch-zero and exact
replacement cases, use the wheel's matching CPython:
`python3 -B tests/installed/ordinary_named_fanout.py /absolute/path/to/preview.whl --eligible-fallback`.
Run the SQLite retry composition with
`python3 -B tests/installed/ordinary_placed_json_retry.py /absolute/path/to/preview.whl`.
Run the PostgreSQL retry composition with
`python3 -B tests/installed/ordinary_postgres_placed_json_retry.py /absolute/path/to/preview.whl`.
