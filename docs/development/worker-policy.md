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

## Retained pair inspection and runtime pin authority (WP06)

The native SQLite `SqliteTaskStore::explain_retained_placement(id,
worker_incarnation)` reads one snapshot on an attached store, including one
opened with `open_read_only`. It reads the exact invocation and its binding,
the exact registration and its slot, and the current placement head (not a
prior attempt's policy). A missing or inactive attached deployment is rejected,
as are malformed identities. No invocation revision or worker slot fallback is
allowed. An unregistered incarnation is stale; a registered incarnation omitted
from an active policy is denied. With a valid registration, an absent invocation
returns `None`. The query separates `Unconfigured`, declared `Compatible`, and
`Denied` using the same policy evaluation as claim; its runtime result is
always `Unknown`. This is a native inspection seam, not an installed API.
`PostgresTasks::explain_retained_placement` uses the same result types and claim
policy predicate in a read-only `REPEATABLE READ` transaction. It also requires
the exact invocation and registered worker incarnation. The focused parity
fixture compiled offline; its live assertions have not run on this change.

### Decision: retain the requirement and observation separately

Start with one exact runtime class: the reviewed relocated CPython image and
import tree on Linux x86-64 GNU, for a bounded scalar task with no additional
runtime dependencies. Exact equality in this class establishes only a match
of these runtime components. It is not a generic environment fingerprint or
an admission rule for existing unpinned routes.

- **Invocation producer — trusted planner/submitter.** Select the required
  runtime from reviewed release inputs for the exact task definition, before
  choosing a worker. For this class the required pair comes from the image and
  tree digests in [`python-relocated-runtime.json`](../../contracts/python-relocated-runtime.json).
  Retain the class and pair immutably alongside the full `InvocationId`,
  `Invocation.definition` and `TaskPlacement` in the submission transaction.
  Replaying the submission cannot add or change the runtime requirement.
  `submit_placed` is the integration seam, not an existing runtime-pin writer.
  The private SDK path has an example of the *producer* pattern:
  [`SdkNamedOrigin::new`](../../crates/flow-store/src/native_task/executable_origin/sdk_named.rs)
  projects authenticated construction loader requirements from
  `ConstructedNamedPlan` into native executable-origin bytes. That route is
  not a placed invocation and its environment record is not the relocated-tree
  pin.
- **Worker producer — trusted deployment launcher on the worker host.** Inspect
  the selected local image and import tree independently of the invocation.
  Reuse the byte observation in
  [`ObservedInterpreter::capture`](../../crates/flow-runtime/src/python_worker.rs)
  and the relocated tree walk in
  [`Location::verify_import_tree`](../../crates/flow-runtime/src/python_location.rs).
  The first computes and checks the opened image digest; the second measures
  the tree and returns an observation only for matching relocated bytes.
  `ObservedInterpreter::into_relocated_observation` carries both measured
  digests from that capture; fixed-path verification supplies no pair.
  A registration producer must require and retain the measured pair rather
  than copy the approved manifest into a worker row or use a fixed-path
  success as evidence. The deployment controller binds
  this observation to the fresh registration for the launch it controls, before
  accepting that incarnation in placement. Bind immutably to the deployment
  and exact worker incarnation; changing the runtime requires a new
  registration. These are trusted deployment observations, not remote
  attestation. The next worker-side seam is binding the launcher's measured
  observation durably in the native worker registration transaction, keyed to
  the active deployment and the newly allocated incarnation. Current
  `register_worker_in_transaction` records the incarnation and logical slot,
  not the observation. It is also used by `configure_local_preview`, so the
  persistence change needs a coordinated trusted registration input rather
  than making a pin mandatory for the existing unpinned routes. This is
  separate from the retained read seam.

`TaskPlacement` capabilities, `PolicySnapshot` support declarations and the
ordinary runner's projection of both sides from the proposed DAG are not these
producers. The SQLite submitter launch diagnostics are not worker observations
either. Do not infer an observation from the required value, a profile,
a version string, a path, or an earlier incarnation.

### One concrete retained query

Extend the SQLite retained-pair test: in its `deployment`, submit
`(one-run, run-v1, mapped-instance)` for `pipeline.load` with definition
`sha256:0f7283ea438cc5a5df8e69813ca5b2f2ef94dd10739ad8b7cbd2b054175d7264`
(the fixture's `blob_digest(b"pipeline.load executable v1")`) and capability
`executor:python`.
Use the second `register_worker("loader")` result as `W2`, not the slot name.
At `v2` the accepted `W2` supports the exact definition and capability and is
in the routed `loaders` pool. In the proposed fixture the planner retains the
following requirement and the launcher observes the same values from a
separately provisioned worker-local relocated runtime before retaining them for
`W2`:

```text
class = INTERNAL_CPYTHON_313_LINUX_X86_64_GNU_RELOCATION_V1
image = sha256:8a9082ea4d03f7bed8b8802934fb4f7c13ebcc182cf8e939946f52058968175f
tree  = sha256:6ebc62f0d78b5b5356b1a4c05e0d99789d080c262933a2bc8ea5161a984e8644
```

The read-only query `explain_retained_placement((one-run, run-v1,
mapped-instance), W2)` currently reports `v2`, declared `Compatible`, and
runtime `Unknown`. A future implementation should report runtime `Match` for
this class only when both exact pins are retained and equal. Exercise the
following controls on the same pair without claiming anything:

| Retained runtime evidence | Expected runtime result |
| --- | --- |
| Either pin is absent, including a replacement `W2` with only `W1`'s observation available | `Unknown`: missing exact evidence |
| Bytes differ (for example the observed tree digest differs), or the class is unsupported | `Unknown`: no verified match; explain the differing component or unsupported class |
| Conflicting records, wrong binding or unverifiable provenance | `Unknown`: cannot establish a unique authoritative pair; never select a convenient value |

The native retained reader is the comparison boundary: take both pins from the
same snapshot as the declaration result, not from query arguments, fresh host
probes, or another database. Keep policy and runtime results separate. A match
does not turn a policy denial into compatibility, establish liveness,
readiness or artifact access, or confer dispatch authority. Neither a match
nor an unknown allocates an attempt, advances an epoch, or consumes protected
admission. Any future route that requires runtime pins must check the same
inputs under its **native claim transaction**, before any of those mutations,
and refuse unknown evidence there. It must still use the existing attempt
fence and verify the actual image and import tree at the launch gate; a
retained observation is not proof that the next process will execute with
that runtime.

The runtime pin producer/consumer design and positive runtime fixture are
follow-on work. The current declared match and runtime `Unknown` do not enable
dispatch or qualify the installed runner or WP06.

Focused behavioral tests:

```sh
cargo test --offline --locked -p flow-store --lib native_task::tests::placement
```

For PostgreSQL, use a fresh disposable database:

```sh
RUSTFLOW_TEST_POSTGRES='<fresh disposable PostgreSQL URL>' \
  cargo test --offline --locked -p flow-store-postgres --test placement_postgres \
  accepted_placement_and_policy_edit_races -- --ignored --exact
```
