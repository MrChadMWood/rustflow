# Task-group and hard worker eligibility

This implements part of the adopted
[worker placement contract](../architecture/r3.2/WORKER-PLACEMENT.md): the pure
Rust predicate and its use by prebound SQLite and PostgreSQL claims. The bounded
[ordinary preview configuration](../runbooks/ordinary-placement.md) uses it
from the installed CLI/SDK.

## Core API

`flow_core::worker_policy` takes normalized, qualified names and trusted facts:

- `TaskGroups::new` validates the catalog and the entire named group graph,
  rejecting missing task/group references and cycles, including in unselected
  groups. `expand` unions explicit tasks with all selected group members and
  deduplicates by task name. `Direct` only includes tasks named in the selected
  group. `Recursive` also includes tasks reachable through child groups. Neither
  mode hides members that a particular worker cannot execute.
- `HardPolicy::compile` resolves one route per task. A task-specific route takes
  precedence over inherited group routes. Without an override, identical
  inherited routes coalesce and different ones are an error; they are not
  unioned and there is no implicit “closest group wins” rule. No route means
  shared mode unless strict coverage requires an explicit route. An explicit
  unconstrained route counts as coverage, not proof that a compatible worker
  exists. In a route, listed values are alternatives within each dimension
  (logical slot, pool, queue), and configured dimensions must all match. An
  absent dimension is unrestricted; an explicit empty set matches nobody.
- `HardPolicy::for_worker` re-expands accepted profile selectors against this
  policy. No allow-list defaults to all supported definitions; an explicitly
  empty allow-list allows none. Exclusions remove tasks even when another
  selector included them. A group match never substitutes for exact accepted
  support for the pinned `(qualified task, definition revision)` or for any
  required execution capability. Capability identifiers are exact facts, not
  version ranges, credentials, or access-control grants. This API consumes
  accepted support facts; it does not derive them from installed packages or
  register a worker.
- `WorkerEligibility::reasons` returns all applicable hard incompatibilities
  for a known task, or an unknown-task reason for a name outside the catalog.
  Use the same pairwise check when listing tasks for a worker or workers for a
  task. A route or allow-list match does not prove support; an empty reason list
  means hard-compatible, not live or ready. Rank or fall back only within the
  hard-compatible set. Compare against configured profiles to diagnose an
  impossible configuration, and against live accepted registrations to diagnose
  temporarily offline capacity; liveness and coverage across profiles are not
  implemented by this slice.

Plain tasks without assets, checks, sensor/schedule evaluations, and executable
reconciliation/control tasks use shared mode by default, subject to their own
pinned definitions and capabilities. Deployments can explicitly route any of
those tasks. An indivisible MultiAsset function is one task, routed once; there
are no selectors for its outputs. Consumers take their own route regardless of
which worker produced their inputs. Routing recovery work never authorizes
repeating the protected business operation. Non-execution control commands and
task readiness/recovery remain separate from these predicates.

## Prebound SQLite and PostgreSQL commands

`SqliteTaskStore::submit_placed` and `PostgresTasks::submit_placed` add a trusted,
immutable `TaskPlacement` to a prebound invocation. The planner supplies the
qualified executable task name and
capability requirements for the exact `Invocation.definition` digest. The store
does not resolve that digest to installed code or independently derive facts.
`InvocationId.task` is an opaque execution-instance key: two mapped instances
with different inputs can use the same definition and route. `InvocationId.revision`
is part of the run/invocation key, not the executable digest or the placement
revision. The API does not infer placement from an instance suffix or allow a
resubmission to change or add its binding. Existing unbound invocations cannot
claim under configured placement.

On both backends, `activate_placement` accepts a complete `PolicySnapshot` from a
trusted deployment controller. One monotonic revision covers the task-name
catalog, groups, routes and accepted worker facts. Activation compares the
expected head before publishing; `None` is valid only before the first update.
The store validates routes, groups and worker selectors. Worker entries use the
fresh registration incarnation, must match that registration's logical slot
in the active deployment, and may not contain two incumbents for one slot.
Registration alone does not approve facts. Replacing a slot in the snapshot
explicitly stops new admissions for the omitted incarnation, without revoking
its currently valid task claims. There is no worker-liveness or drain orchestration
in this API; approved capabilities are declarations, not sandboxing or security
isolation. Database access and trusted submitter/controller authority remain
deployment responsibilities.

Before the first activation only, the native store is in **unrestricted prebound
coordination mode**: registered workers may claim ready tasks without a placement
check. Once configured there is no fallback, including for an empty snapshot,
omitted incarnation, unbound invocation, or incompatible capabilities. `ready`
still discovers candidates without regard to placement. SQLite uses `BEGIN
IMMEDIATE` for both commands. PostgreSQL shares the placement-head row for claims
and locks it exclusively for activation. Independent claims can hold the shared
lock concurrently. Claim checks the authoritative snapshot inside the
transaction, before inserting a dispatch or advancing the epoch. The attempt
records the immutable snapshot revision (or NULL before activation) along with
its worker incarnation. A claim that wins the race records the old revision;
an activation that wins makes claims check the new one. Completion and renewal
use the existing individual task fence, not the latest snapshot. Policy edits
do not reset attempts or holds.

Both adapters share bounded snapshot validation in
`flow_core::worker_policy::prebound`. They recompile the current snapshot on claim
and store accepted revisions without garbage collection. Limits: 256 KiB per
snapshot, 256 catalog tasks and supported definition revisions per worker, 64
groups, 32 approved incarnations, 32 required or advertised capability labels,
and 32 values per pool, queue or route dimension. Labels use the native control
key grammar (ASCII letters, digits, `_`, `-`, `.`, `:`, at most 128 bytes).
Each database is its own placement authority; activation is never synchronized
across independent SQLite and PostgreSQL databases. The installed ordinary
runner derives support from the exact local DAG and diagnoses configured coverage
against the proposed local cohort, not a distributed liveness service. The
prebound commands still do not implement
cross-run protected admission; denial is verified against native dispatch and
epoch state only.

Focused behavioral tests:

```sh
cargo test -p flow-core --test worker_policy --locked
cargo test -p flow-store --lib native_task::tests::placement --locked
bash tools/test-native-postgres.sh
```
