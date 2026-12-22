# Task-group and hard worker eligibility

This implements part of the adopted
[worker placement contract](../architecture/r3.2/WORKER-PLACEMENT.md): the pure
Rust predicate and its use by prebound SQLite and PostgreSQL claims.

> **Status.** The installed ordinary placement route (`--placement` on `flow
> run`/`resume`, `flow placement-domain`, `discover-placement`,
> `inspect-placement` and the SDK `placement=` arguments) was deleted. The
> product's task eligibility, groups, routes and owned domains are the
> [shared deployment](../runbooks/shared-deployments.md#which-worker-runs-which-task)
> policy. The store-level placement code described below remains in
> `flow-store` and `flow-store-postgres` but no product command reaches it, and
> the installed journeys named below (`ordinary_placement.py`,
> `ordinary_route_claim_race.py`, `ordinary_object_capabilities.py`,
> `ordinary_postgres_placed_orders_merge.py`) no longer exist. Read the rest of
> this page as the design record of that removed route.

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
  hard-compatible set.

In the policy model, executable tasks use shared mode by default, subject to
their pinned definitions and capabilities. These rules also apply to checks,
evaluators and reconciliation tasks when an execution route exposes placement.
An indivisible MultiAsset function is one task, routed once; there are no
selectors for its outputs. The installed `flow materialize --placement` route
binds a standalone all-required producer once and enforces it at native claim
(runbook). Consumers take their own route regardless of which
worker produced their inputs. Routing recovery work never authorizes repeating
the protected business operation. Non-execution control commands and task
readiness/recovery remain separate from these predicates. See the
installed task and control defaults
for the supported local commands and their separate authority requirements.

### Read-only coverage for one proposed owned domain (WP07)

`flow_core::worker_policy::explain_domain_coverage` takes one pinned view of
the catalog, groups and hard routes, an explicit task/group selection for the
domain, and the exact definition and capability requirements for its members.
Use all relevant pins, including multiple revisions when applicable. Group
expansion deduplicates membership; empty domains, missing member pins, and pins
outside the selection are input errors. Strict route validation still applies
to the whole pinned catalog. A missing strict route or contradictory inherited
routes return the existing typed policy error, not a capacity diagnosis. An
explicit task route can resolve conflicting inherited routes as usual.

Supply the complete configured cohort for this proposed assignment, including
offline candidates and a known online/offline observation for each exact
candidate. Do not pass a live-only registry view or treat unknown availability
as offline. The report lists the hard reasons for each profile and task pin.
`Impossible` means no supplied profile can cover the whole domain: different
profiles covering the members individually is insufficient. `QualifiedOffline`
means at least one profile covers the whole domain but all such profiles are
reported offline. `QualifiedOnline` means one or more common profiles are
reported online. Changing only availability cannot change any hard reason.

This pure report does not resolve live registrations, set queue state, select
an owner, or authorize dispatch.

The installed ordinary runner explains configured coverage before it opens a
store (`crates/flow-cli/src/bin/local_preview/placement.rs`). It lists every
task with contradictory inherited routes (task, groups and slots), every task
without a route under `strict_routes`, and the offending name for unknown
group references and cycles. For PostgreSQL owned domains it first checks
that the domains partition the graph and names every task in no domain or in
several (the backend's `bind` refuses the same plan without detail). It then runs
`explain_domain_coverage` over the complete authored cohort, online and
offline: an `Impossible` domain is refused with each profile's blocking
reasons per member, and an owner slot outside the common profiles is refused
with the profiles that could own the domain. `flow explain` gives the same
refusals. A compatible offline owner leaves the domain queued, and in shared
mode `retain_offline` durably queues eligible offline-only work at epoch zero
(see the runbook).

### Explicit resolution of overlapping routes (WP18)

The installed configuration's `task_routes` map is the explicit resolution for
overlapping group routes: it becomes the snapshot's `task_routes`, which
`HardPolicy::compile` applies before any inherited group route, so claims on
both backends enforce it. `strict_routes` sets `require_explicit_routes`.
Policy replacement uses the existing compare-and-set on the placement head:
of two concurrent replacements expecting the same revision exactly one
installs, the other is refused without registering workers, and an attempt
admitted under the earlier revision completes on its own fence.

### Fixed owned domains for native PostgreSQL admission

`PostgresTasks::configure_owned_local_preview` installs a fresh scalar graph
and its accepted placement policy in one transaction.
`configure_owned_local_objects` does the same for a fresh local managed-object
graph. It installs the same object plan, input pins and per-task bindings,
including the derived decoder, project and artifact-access labels, as shared
placed objects. Ordinary scalar, JSON, trusted pickle and pinned custom results
then share one claim, artifact verification, acceptance and recovery path;
only the admitting grant differs. Owned domains add no object route. Each `DomainSpec` selects
tasks through the existing task/group selectors and names an initial logical
owner slot. Every invocation must belong to exactly one domain in owned mode.
The placement backend uses `explain_domain_coverage` over exact definition
revisions, hard routes, capabilities, and all configured online and offline
profiles. An initial slot that cannot cover the entire domain is refused; a
compatible offline slot leaves the domain queued without an admitting owner.
Shared configuration uses the existing API and has no domain settings.

The backend stores immutable domain membership for this graph. Workers use
the accepted placement revision and `owned_domain` state to construct a
`DomainGrant` for `owned_control::Control::claim_owned_ordinary`. The claim
takes the placement lock and verifies the domain, owner incarnation and
generation under a shared domain lock before the ordinary claim predicates.
A stale grant, a draining domain or an ordinary claim without a grant returns a
miss. A candidate from the ready list is only a hint.

`drain_owned_domain` stops admission under the expected generation.
`handoff_owned_domain` requires that same draining generation and a
replacement incarnation accepted under the graph's policy and eligible for the
whole domain. It publishes the next generation. Its `ActiveTasks` argument
selects the transfer form. `Settle` is ordinary drain-first transfer and also
requires no active task in the domain. `Retain` is the explicitly allowed
handoff with active tasks: it still requires the drained generation but leaves
every active attempt on its own claim. A valid attempt can renew and complete
during drain, and after either handoff, using only its existing fence. The
replacement's claim of an active member misses, an old generation can never
admit again, and the transfer does not end, revoke or requeue any attempt.
Task expiry, cancellation, receipts, predecessor checks and holds retain their
ordinary meaning; a retained attempt that expires settles through ordinary
recovery, so a hold stays held. The operator can read the domain after an
uncertain reply.

The [installed owned route](../runbooks/postgres-preview.md#own-fixed-scheduling-domains)
reopens the exact retained plan, domain selections, initial logical slots and
accepted profiles. For an object graph, `reopen_owned_local_objects` also
checks the exact retained object plan and returns the task cut. The runner
verifies any required accepted object bytes in the artifact root before a
worker claims. A retained attempt of an object task publishes its encoded bytes
on its own fence. The bytes are verified before the single acceptance, and a
second result on that fence is refused. It captures the applied grants once for its cohort. A
drained or replaced cohort cannot acquire the new grant by refreshing its
ready list. Source-free operator commands bind edits to an inspected deployment
incarnation, placement revision, domain and generation.

`handoff_owned_domain_fresh` uses the same `ActiveTasks` check with an exclusive
placement-head lock. It appends a policy revision and advances the target domain
generation in one transaction. It registers from retained facts for an eligible
offline slot, or replaces the target domain's incumbent slot when no other domain
uses that incarnation. Old registrations and policy revisions remain readable
for admitted attempts; with `Retain`, a retired incumbent's active attempts still
renew and complete on their original fences. The initial policy revision pins the authored profiles
and their original online/offline declarations; exact reopen checks that pin
before using the current applied roster. Capabilities, routes, membership, and
domain eligibility are fixed. Shared policy replacement and restore activation
refuse owned graphs.

The generation history does not label the transfer form. A retained transfer
is visible as an admission of the earlier generation whose attempt ended after
the next generation was applied. The PostgreSQL test
`configured_placement::owned_domain::retained_active_handoff_keeps_claims_and_fences_the_stale_owner`
holds the old owner's completion inside its transaction while a `Retain`
handoff commits, then accepts it. It also checks stale grants from both
generations, expiry into a hold, a fresh incumbent replacement with active
attempts, and the passive restore validator over that history. The installed
`ordinary_postgres_owned_domains.py --retain-active` journey runs the same
transfer through the CLI and SDK while the original runner's body is active.

The owned plan pins each domain's immutable executable members and eligibility.
Every handoff retains its applied generation and roster revision; every owned
admission records its generation and pins the original fence and predecessor
evidence in the admission transaction. The installed passive restore validates
those pins and the settled scalar receipt/hold history before and after assigning
a fresh inactive incarnation. It does not rewrite worker or attempt history or
issue copy-side admission authority.

The installed `ordinary_postgres_owned_domains` fixture can pair the stock
inactive copy with an exact-cut `local_preview_postgres` test executable.
Pass that executable with
`--stale-fence-probe`. It reads the original owned worker, admission grant and
attempt fence from the inactive source. Against the copy, the old attachment,
claim and late completion are refused as inactive; a passive attachment under
the new incarnation still reads the original accepted receipt. The installed
fixture also refuses activation under either incarnation and compares the
original and copied histories after all probes.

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
public prebound submission command does not attach protected admission.

### SQLite policy edits while a write is held (P39)

The native SQLite test `regrouping_held_write_preserves_exact_once_recovery_authority`
uses the internal submission seam to bind placement to a gated write-once
task, then expires an authorized attempt into a native hold. An actual policy
update moves the task to another group and pool. The newly compatible worker
can claim and complete unrelated ordinary work, but neither ordinary claim
nor gated reservation can claim the held invocation or another invocation
with the same write-once identity.

Only the existing exact operator audit and its one-time reservation transfer
the write exclusion to the named replacement. A mismatched request or a worker
denied by current placement does not spend the audit or change the hold. The
replacement still requires a fresh gate grant; the original attempt retains
its admission guard and original placement revision even after the replacement
finishes. This fixture exercises a deliberate repeat with recorded possible
overlap and duplicate effects, not proof of non-start or safe redispatch.
This SQLite fixture uses no installed or public protected dispatch and does not
cover optional task-domain ownership; for placed protected work on PostgreSQL,
including the installed route, see the WP11 sections below.

### PostgreSQL worker, route and regrouping changes over held writes (WP11)

`no_repeat_recovery_postgres::worker_route_and_regroup_changes_keep_protected_admission_and_holds`
expires an authorized gated write-once attempt and an operation-keyed protected
claim (application key `B1`, one resource) into native holds, and checks that
neither original fence can renew or complete. The original worker and two
newly registered workers then cannot claim, reserve or protected-claim either
invocation. Before any placement policy, a
new run that regroups `B1` with `B2` under a new operation and a new-run
write-once backfill of the held partition are refused; a disjoint `B2`-only
operation runs. Two real policy revisions then route ordinary placed work to
the original pool and move the group and the other workers to a recovery pool;
ordinary work completes under each revision while the held originals stay
refused. After a reopened session, the attempt, reservation and acceptance rows
for the originals and both holds are unchanged.

On PostgreSQL, unplaced protected and write-once invocations have no route once
a placement policy is active: a new claim is `PlacementDenied`
(`UnboundInvocation`), while the held originals return no permit before any
route is evaluated.

### Placed protected and write-once claims on PostgreSQL (WP11)

`PostgresTasks::submit_protected_placed`, `submit_once_placed` and
`submit_planned_gated_once_placed` pin a trusted `TaskPlacement` together with
the protected binding or write-once route; the stock local ordered destinations
use `submit_placed_ordered_gated_consumption`, which binds the fixed
`local_orders_placement` for its kind (`orders-merge` requiring
`destination:orders-merge`, `orders-inbox` requiring
`destination:orders-inbox`). Exact replay is idempotent and a different
placement binding for the same invocation conflicts. Protected, gated and
write-once claims share the ordinary claim transaction: once the invocation is
ready and its route matches, the active revision is checked under the shared
placement-head lock before operation keys, once guards, write reservations or
the attempt are created. A denial returns every hard reason and rolls the whole
claim back, so it consumes no epoch, key, guard or reservation; the attempt of
an admitted claim records the revision it validated. Held invocations are
refused before any route is evaluated, so no policy edit, worker replacement or
regrouping can turn a held original into a claimable one, and placement never
grants the once-recovery audit or a repeat.

`no_repeat_recovery_postgres::placed_protected_claims_obey_placement_and_keep_holds_across_policy_changes`
activates a revision routing group `loading` to pool `loaders` with a
`warehouse` capability requirement. A worker without the capability
(`MissingCapability`), a worker outside the group and pool (`OutsideAllowList`,
`PoolMismatch`) and an unlisted worker (`WorkerNotAccepted`) are refused for a
placed gated write-once and a placed operation-keyed protected claim, twice,
with no change to attempts, reservations, keys or guards. The compatible worker
is admitted under revision 1; both attempts lose their lease and are held. A
second revision regroups the task into `recovery-loading`, routes it to pool
`recovery`, approves a newly registered replacement there and keeps the
original outside the route. Neither held original, a regrouped `B2+B1`
operation nor a backfill of the held partition is admitted to any worker; a
disjoint placed protected `B2`, a placed write-once of another partition and
ordinary placed work complete on the replacement; and all retained protected
rows are unchanged, including after reopening. Removing the placement check
for protected and write-once claims (mutation) makes this test fail.

The installed route is
`flow capture ordered-placement`
with `ordered-deliver --worker-incarnation`;
`tests/installed/ordinary_postgres_placed_orders_merge.py` runs the same
no-repeat journey on the stock ordered merge with the exact wheel. Neither
covers task-domain ownership of protected work, operator recovery under
placement, independent hosts or physical stop.

### Excluded capabilities and route changes during a claim (P35, P36)

A claim that the current snapshot denies returns `PlacementDenied` with every
applicable hard reason, such as `UnsupportedRevision` for a definition revision
the worker does not support, or one `MissingCapability` per absent label.
Known object decoder, project and artifact-access requirements are ordinary
exact capability labels in the planner's binding (for example
`decoder:pickle-v1`, `project:sha256:…`, `artifact:managed`). The store compares
them as declared facts; it does not probe the worker. The installed ordinary
runner derives them from the exact object graph rather than from authored
labels: `artifact:managed` for every task that writes or reads a managed
object, one `decoder:<codec>-v<version>` per decoded object input, and
`project:<origin digest>` for each custom codec module the task encodes or
decodes, using the verified installed-wheel origin pin. Authored `requires`
and profile `capabilities` cannot use these namespaces. Local slots share the
verified artifact access, so a profile provides every derived label unless its
`object_access` list withholds some; it cannot add a label the graph does not
require (`crates/flow-cli/src/bin/local_preview/placement.rs`). The project
label is measured: the launcher's bounded runtime probe of each online slot
also pins every graph custom codec module in that slot's interpreter without
importing it, and a slot whose environment holds a different codec package
version (or none) does not provide `project:<origin digest>`. Its custom codec
work is denied with `MissingCapability` before dispatch instead of failing the
pinned load after a claim (`placement/runtime_probe.rs`). Offline profiles are
measured when a later command brings them online. The denial rolls back the
whole claim transaction: the invocation stays ready at epoch zero with no
attempt, lease or dispatch, and repeating the denied claim changes nothing.
The same worker can still claim its compatible work, and a compatible worker
later takes the denied invocation's first attempt. `explain_retained_placement`
returns the same reasons without claiming.

A claim and a route or capability edit linearize on the transaction that holds
the placement authority first: the SQLite writer lock (`BEGIN IMMEDIATE`), or
PostgreSQL's placement-head row (shared for claims, exclusive for activation).
If the claim holds it first, the edit waits and the admitted attempt records
the revision the claim validated. If the edit holds it first, the waiting claim
validates the newly committed revision. A narrowing edit denies it and a
widening edit admits it. A route previously inspected as compatible cannot
admit work after a narrowing edit commits. Edits never revoke admitted
attempts, which complete on their own fences.

```sh
cargo test --offline --locked -p flow-store --lib \
  native_task::tests::placement::route_claim
RUSTFLOW_TEST_POSTGRES='<fresh disposable PostgreSQL connection config>' \
  cargo test --offline --locked -p flow-store-postgres --test placement_postgres \
  route_claim::route_change_and_capability_exclusion_at_claim -- --ignored --exact
```

The SQLite fixtures pause one real transaction in its commit hook, while it
holds the writer lock. They release it only after the other command has
reported `SQLITE_BUSY` to its busy handler. The PostgreSQL fixture observes each
waiter in `pg_blocking_pids` before releasing a separate session's row lock.
These are native prebound tests on one database.

The transactional order (P36) is therefore:

1. A claim reads exactly one placement revision, the head inside its own
   placement-authority transaction, and evaluates the task's routes, groups,
   allow/exclude selectors, required capabilities, supported definitions and
   the worker's accepted incarnation all from that one snapshot. The attempt
   records that revision. There is no claim validated against a mix of
   revisions and no cached or advisory policy grants admission; the installed
   runner's own eligibility filter only decides which claims to attempt.
2. An activation that commits before the claim acquires the authority applies
   to it. In particular, once an activation that moves a route or replaces the
   roster commits, no worker it excludes (including every incarnation of an
   earlier roster) is admitted.
3. An activation that commits after the claim does not retroactively
   invalidate the admitted attempt. It keeps its epoch, worker and recorded
   revision and renews and completes on its own fence; there is no fencing on
   the next renewal or completion. Use explicit cancellation to revoke one.

The installed race `tests/installed/ordinary_route_claim_race.py` (SQLite,
and `--postgres` on a private PostgreSQL 16 socket) checks this with real
processes. Every task of a 64-task scalar DAG has an explicit task route,
alternating between the two online slots on successive revisions. A controller
repeatedly resumes the configured run with the inspected `expected_revision`
(up to 24 times), each time moving every route to the other slot. Every resume
is a new process whose fresh incarnations start claiming at once while the
workers of earlier processes finish their admitted bodies, complete and
retire. An observer reads the head and all attempts from one read snapshot
every few milliseconds. The check requires a contiguous history whose stored
routes alternate as activated, one epoch-1 attempt and one body effect per
task, a worker that belongs to the recorded revision's roster and route, a
recorded revision no older than the head observed before the attempt first
appeared and no newer than the head when it appeared, and acceptance of
attempts that were still running when a newer activation was observed. Each
round requires at least three revisions to have admitted work. The second
round also holds the placement authority (the SQLite writer lock or the
PostgreSQL head `FOR UPDATE`) for random 10-60 ms intervals so claims,
completions and activations queue together.

Free-running workers rarely attempt a claim at the instant of an activation,
because the runner rereads the head before each pass. With `--postgres` the
check therefore also forces that order: it holds the head, waits until the
replacement's activation is queued on it, releases the original worker's body
gate and waits until that worker's claim of the remaining ready task is queued
behind the activation. After release the activation commits first; the queued
claim of the now-excluded worker admits nothing, and the replacement's worker
takes the task under revision 2 while the original attempt completes on its
fence. A claim queued longer than the runner's exchange budget (one seventh of the
lease, 5 s for the stock 35 s lease) ends that runner with exit status 2 ("local worker authority could not be confirmed")
without admitting anything. SQLite's busy handler does not order waiters, so
the forced order on SQLite is covered only by the native commit-hook fixtures.
All of this is same-host evidence on one database per run.

The installed check
`tests/installed/ordinary_object_capabilities.py` (SQLite, and `--postgres`)
covers derived object requirements: a slot withholding the pickle or JSON
decoder runs the producer while the consumer stays ready at epoch zero with an
explained `missing_capability` denial, then a compatible peer takes its first
attempt; a slot without the custom codec's project or without artifact access
is explained the same way. Both backends cover JSON, trusted pickle and the
pinned custom codec project. Neither covers independent hosts or task-domain
ownership.

### Drain, revocation and hard-pin failover in configured mode (WP10, WP12)

Owned domains fix capabilities and routes, so these cases use configured
(shared) placement. A complete replacement snapshot that omits an incarnation
or withdraws its capability is the drain: the omitted incarnation admits
nothing more, while its admitted attempts keep their fences and revisions.
Explicit revocation is the ordinary per-task cancellation, which converts an
active attempt into a native hold; it is not a placement operation. A
single-slot route is a hard pin. Alternatives in the route, or an explicit
reroute in a later snapshot, are the only failover, and each claim still
re-evaluates every hard reason. The installed
`tests/installed/ordinary_placement.py --drain-failover` journey runs both on
SQLite and the dedicated-socket PostgreSQL fixture. See the
runbook.
Failover here is a declared offline profile and a trusted policy edit, not
observed liveness or automatic detection of an absent worker.

### PostgreSQL same-slot replacement (WP14, native)

`register_worker("loader")` allocates a fresh incarnation on every call; the
logical name is not a replay token. The replacement registers independently
and cannot claim just because the incumbent's profile matched the same slot.
The controller must explicitly replace the incumbent's exact incarnation with
the replacement's in a complete policy snapshot, using the current head as
the compare-and-set input. Approving both together is invalid. A stale head
cannot roll the policy back or change a claim or receipt.

The live regression reconnects and reuses the exact retained incumbent
identity, then makes the controller win a PostgreSQL lock race against a claim
from that identity. It checks both registrations against the exact queued
invocation, and the first claim by the replacement retains the new policy
revision. Substituting the new incarnation into the incumbent's old fence
cannot renew or complete its live attempt or replay its accepted completion.
The exact incumbent fence can still finish its live attempt, and exact
accepted replay returns the retained receipt. This is client-session restart
evidence, not a server restart, a worker-process execution test, production
provisioning, or installed dispatch.

```sh
RUSTFLOW_TEST_POSTGRES_WORKER_REPLACEMENT='<fresh disposable PostgreSQL connection config>' \
  cargo test --offline --locked -p flow-store-postgres --test placement_postgres \
  same_slot_replacement_preserves_exact_native_authority -- --ignored --exact
```

## Retained pair inspection and runtime pin authority (WP06)

Retained discovery answers both directions from one read snapshot.
`discover_local_preview_placements` (SQLite and PostgreSQL) reads every task
of the configured graph, or one selected task, at the current head. For each
task `PolicySnapshot::discover_task` returns `registered_workers`, the hard
result and reasons for every accepted incarnation, alongside the existing
compatible list and offline profiles. The installed
`flow discover-placement --worker INCARNATION` projects those rows onto one
registered incarnation, with its own admitted attempts; a replaced incarnation
is reported as not accepted. These queries explain definition support,
routes, allow-lists, exclusions and capability labels (including derived
decoder, project and artifact-access labels), and the version-level runtime
pins described in [Measured local runtime identity](#measured-local-runtime-identity).

### Measured local runtime identity

The configured local runner is the launcher of its own cohort: it starts each
online slot's worker with one selected interpreter (the profile's absolute
`python`, or the runner's own). Before registration it runs that exact
interpreter once (`-I`, cleared environment, 30-second deadline, 4096-byte
report) and keeps the SDK's `environment()` projection: `implementation`,
`python` (release), `system`, `machine` and `sdk` (installed distribution
version). An interpreter that cannot report refuses the launch. The cohort
registration transaction retains that canonical JSON once on the fresh
incarnation's row (`worker.runtime`, at most 1024 bytes, insert-only; SQLite
format 98, PostgreSQL constraint `worker_runtime_v1`). The measurement is not
part of the policy snapshot and is never copied from a requirement, profile or
earlier incarnation. Registrations by other routes (unconfigured, owned
domains, DB-host registration) retain none.

A task's optional pins come from the placement file's top-level
`runtime` map (`implementation`, `python` as `MAJOR.MINOR` or an exact
release, `sdk`; at least one) and are part of its immutable `TaskPlacement`
binding (absent pins leave existing binding bytes unchanged). Comparison is
exact, except that a `MAJOR.MINOR` pin matches its releases. Each unmet pin
is one hard reason: `implementation_mismatch`, `interpreter_mismatch` or
`sdk_mismatch` with `required` and `observed`; an incarnation without a
measurement gets `runtime_unobserved`.

- Prospective `flow explain` measures the configured online interpreters and
  adds these reasons per pair; offline profiles are compared when they register.
- Retained discovery adds them to `registered_workers` reasons and reports each
  incarnation's retained `runtime`.
- `explain_retained_placement` keeps policy and runtime separate:
  `NotRequired`, `Match(required)` or `Mismatch(required, reasons)`, plus the
  `observed_runtime`.
- The native claim transaction (SQLite and PostgreSQL, configured and
  unconfigured) reads the claiming incarnation's retained measurement and
  refuses a mismatched or unmeasured runtime before allocating an attempt or
  advancing the epoch (`PlacementDenial::Incompatible` with
  `Ineligible::Runtime`).

This is a trusted local measurement, not attestation: a later in-place change
to the selected environment is not detected, and it does not establish the
exact relocated-runtime class below, whose digest pins and launch-gate
verification remain a separate, unimplemented candidate.

The native SQLite `SqliteTaskStore::explain_retained_placement(id,
worker_incarnation)` reads one snapshot on an attached store, including one
opened with `open_read_only`. It reads the exact invocation and its binding,
the exact registration and its slot, and the current placement head (not a
prior attempt's policy). A missing or inactive attached deployment is rejected,
as are malformed identities. No invocation revision or worker slot fallback is
allowed. An unregistered incarnation is stale; a registered incarnation omitted
from an active policy is denied. With a valid registration, an absent invocation
returns `None`. The query separates `Unconfigured`, declared `Compatible`, and
`Denied` using the same policy evaluation as claim; its separate runtime result
compares the binding's pins with the incarnation's retained measurement. This is a native inspection seam, not an installed API.
`PostgresTasks::explain_retained_placement` uses the same result types and claim
policy predicate in a read-only `REPEATABLE READ` transaction. It also requires
the exact invocation and registered worker incarnation.

### Source-built PostgreSQL operator (local Linux only)

Use this example to reopen one retained pair in a fresh process, without the
planner or worker running. The store must already exist with an active
deployment, registered incarnation and retained invocation. This example never
initializes a store, registers workers, publishes policy, or attempts a claim.
It is not installed, and stock prospective `explain` is unchanged.

Before using it, the deployment owner reviews the endpoint, database, reader
role, deployment and exact pair, then supplies a version-1 JSON profile:

```json
{
  "version": 1,
  "socket_dir": "/absolute/owner/private/socket",
  "port": 5432,
  "database": "flow_db",
  "reader_role": "placement_reader",
  "namespace": "example",
  "deployment_incarnation": "deployment-one",
  "run": "run",
  "revision": "run-revision",
  "task": "mapped-0",
  "worker_incarnation": "exact-id-from-registration",
  "worker_slot": "loader"
}
```

- Provision a trusted local PostgreSQL Unix socket (no TCP) using peer
  authentication for the dedicated reader login. The socket and its directory
  must belong to the operator's effective UID, both with mode `0700`.
  The profile must be an absolute path to a regular file with mode `0600` in
  a directory with mode `0700`, both owned by that same UID. Prefixes must
  be real directories owned by root or that UID, without group/other write
  access (a root-owned sticky prefix such as `/tmp` is allowed). Symlinked
  prefixes, profiles and endpoints are refused. This is one trusted local
  owner, not isolation against code running with the same UID or against the
  database administrator. Do not delegate profile creation to task code.
- On the **already initialized** database, provision the reader with `CONNECT`
  on that database, `USAGE` on `flow_native_v1` and `SELECT` on its `deployment`,
  `invocation`, `worker`, `placement_head` and `placement_policy` tables.
  Give it no ownership, write privileges, writable security-definer entry
  points, or membership in elevated roles. Configure this OS/DB role mapping
  in the server's local peer rules. The example does not administer or certify
  server configuration. The fixture provisions the grants and proves that
  the reader login cannot update the store even on a session with ordinary
  transaction defaults.
- Take all three invocation keys and the registered worker incarnation from
  trusted native provisioning; the slot is an additional expected binding,
  not an alias for the incarnation. The profile is limited to 4096 bytes;
  unknown fields and unsupported versions refuse. Use lowercase ASCII
  letters, digits and underscores (1–63 bytes) for the database and role.
  There is no DSN, password, stdin request, environment fallback, or command
  line identity override.

```sh
scratch=$(mktemp -d /tmp/opencode/pg-placement-build.XXXXXX)
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo build --offline --locked -j1 -p flow-store-postgres --example retained_placement
"$CARGO_TARGET_DIR/debug/examples/retained_placement" "$OWNER_PROFILE"
```

Success prints one version-1 JSON line with the retained invocation,
definition, deployment, worker incarnation and slot. `placement_revision` is
the current policy snapshot's revision, not an attempt or cached profile
revision. It is `null` when `policy` is `unconfigured`. `policy` can also be
`compatible` (accepted declarations match) or `denied` (machine-readable
`reasons`, such as `outside_allow_list` or `worker_not_accepted`, from that
same snapshot). A denial is a successful advisory read. A fresh process
using the same profile sees a committed group edit without changing the
invocation or registration. Every successful read reports `runtime`
(`not_required`, `match` or `mismatch`) independent of policy incompatibility, `liveness: "not_assessed"` and
`admission_authority: false`.

Missing or unsafe provisioning, an inactive or wrong deployment, an
unregistered incarnation, a missing exact invocation, or a mismatched
expected slot returns a nonzero exit with no report. No sibling, old
revision, or alternate worker is substituted. There are short connection,
statement and lock timeouts and a 15-second local process deadline (exit
124); a timeout reports no compatibility or cleanup guarantee. The native
snapshot and read-only login are used for the read, not for exercising any
write capability.

Run the separate-process regression from the repository root using the
already-cached `postgres:16.4` image and Docker:

```sh
bash tests/postgres_retained_placement_fixture.sh
```

This uses a private Unix socket with no network and fresh disposable
databases. It checks repeated exact reads across a group edit and a refused
stale edit, wrong deployment/slot/revision, and refusal of missing, oversized,
or unsafe provisioning (including symlink aliases). It verifies unchanged
native table rows (including row versions) and a ready invocation with epoch
zero and no attempt. It also runs the adjacent native placement races and
same-slot replacement checks. No installed, cross-host or live dispatch acceptance
is implied.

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

### Private selected local launcher handoff

The existing local preview caller is not a source of this selection:
[`runner::run`](../../crates/flow-cli/src/bin/local_preview/runner.rs) registers
the configured cohort from the proposed placement before `run_workers` starts
it. The unconfigured `work` branch registers by slot but does not have a
deployment-owned relocated runtime selection either. Leave both without
relocated-class pins (the version-level measurement above is a different class).
The caller for this candidate is the **private worker-host launcher** that
provisions and controls the individual worker, immediately before that
worker's fresh registration, not a submitter configuring a cohort or a reader
inspecting one.

The [private executable example](../../crates/flow-runtime/src/python_worker/local_launch_example.rs)
shows that caller and its input:

1. The provisioner supplies the exact deployment (namespace **and**
   incarnation), intended logical slot, and absolute canonical executable in
   its stable private relocated tree. The launcher owns this selection through
   registration and any subsequent separately authorized use. `begin`
   consumes the selection to identify one pending worker launch with a fresh
   correlation ID, not an existing worker incarnation.
2. `PendingLaunch::register` consumes that launch. It captures the selected
   interpreter, refuses a different resolved path or lack of relocated tree
   evidence, and sends the opaque measured pair with the exact deployment,
   slot, and launch ID to one trusted fresh-insert call. There are no planner
   facts in the input. The future private native sink must check the deployment
   is still active and retain the pair with the newly allocated incarnation
   **in the same registration transaction**. Only that call's direct
   acknowledgment may return the new incarnation to the pending launch. The
   correlation ID is not a database lookup key or a retry token.
3. A stale deployment, mismatched acknowledgment or missing response leaves
   no usable handoff for that launch. A missing response is not proof the
   insert failed. Do not read the slot or replay a measurement to recover the
   launch. A separately authorized replacement needs its own selection,
   observation and new registration. Even a successful handoff is not a
   claim or a process-launch permit. A later authorized launch must use the
   same selected executable and the independent gate checks.

The example copies reviewed bytes into an owner-private fixture and uses an
in-memory fresh-insert stand-in with independently selected active deployment.
It exercises exact measured digests, stale deployment, a read returning an
earlier same-slot registration, a mismatched acknowledgment, a lost
acknowledgment followed by a new intent, and image/tree/path substitutions
(including a fixed-path selection). It starts no Python process, writes no
SQLite state, and grants nothing from a read. Keeping the selected tree stable
is the provisioner's duty, not an OS lease or attestation; the fixture's input
installation is just a source for the byte copy, not a supported deployment.

Run from the product checkout on Linux x86-64 GNU with the already provisioned
reviewed CPython installation:

```sh
TMPDIR=/tmp/opencode RUSTFLOW_TEST_FIXED_PYTHON=/absolute/path/to/reviewed/bin/python3.13 \
  cargo test --offline --locked -p flow-runtime --lib \
  python_worker::local_launch_example::reviewed_local_launch_hands_off_one_fresh_registration \
  -- --ignored --exact
```

### One concrete retained query

The SQLite retained-pair test uses synthetic executable metadata: in its
`deployment`, it submits
`(one-run, run-v1, mapped-instance)` for `pipeline.load` with definition
`sha256:0f7283ea438cc5a5df8e69813ca5b2f2ef94dd10739ad8b7cbd2b054175d7264`
(the fixture's `blob_digest(b"pipeline.load executable v1")`) and capability
`executor:python`. This is not an authenticated executable definition and
does not have a runtime requirement. The second `register_worker("loader")`
result is `W2`, not the slot name. At `v2` the accepted `W2` supports the
exact definition and capability and is in the routed `loaders` pool.

For the composed pin candidate, substitute the exact invocation and binding
from `ReviewedScalar` below and use its task and supported definition in the
policy. The planner requires the following pair; the launcher must independently
measure its worker-local relocated runtime before retaining evidence for `W2`:

```text
class = INTERNAL_CPYTHON_313_LINUX_X86_64_GNU_RELOCATION_V1
image = sha256:8a9082ea4d03f7bed8b8802934fb4f7c13ebcc182cf8e939946f52058968175f
tree  = sha256:6ebc62f0d78b5b5356b1a4c05e0d99789d080c262933a2bc8ea5161a984e8644
```

The read-only query `explain_retained_placement((one-run, run-v1,
mapped-instance), W2)` currently reports `v2`, declared `Compatible`, and
runtime `NotRequired` (it has no version-level pins). A future implementation
of this class should report a match only when both exact pins are retained and equal. Exercise the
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

### Planner-side input and handoff for the bounded scalar

There is no authenticated executable behind the synthetic `pipeline.load`
digest. The configured ordinary runner's graph comes from a project request;
`child::verify_declarations` checks that source and task declarations agree,
not that a trusted planner has approved their runtime. The workspace and SDK
origin proofs described above do not authenticate the ordinary placed graph.
An approval for a real task needs the owner-authenticated *executable plan
including the source/callable and exact required placement*, associated
with the approved release runtime. An opaque digest, placement capability,
or a project supplying identical bytes cannot create that approval.

[`ReviewedScalar::plan`](../../crates/flow-cli/src/bin/local_preview/placement/runtime_requirement.rs)
supplies that input for **one private inspection fixture**. The planner
owner selects the source and its exact `load` task (returns integer `1`, no
inputs, application dependencies, or overrides), its `executor:python`
placement binding, and its release manifest in compiled source. The baseline
RustFlow decorator is not an application dependency or part of the measured
Python tree. The fixture uses `Plan::read`, `Graph::new` and
`Config::task_placement`, not another executable digest or placement algorithm.
Its invocation is `(local-preview-v1,
sha256:9fcef1b98e606466d4dba109b0ea893b0d19984b9f51006f33caebfb7fa5a900,
load)`; `Invocation.definition` has the same digest for this builder.
There are no worker profiles in the approval. The private projection occurs
at executable entry and `TaskPlacement` lowering, before `Config::prepare`
evaluates candidate profiles. It does not read a worker, path, or observation.
The installed runner does not call this seam even if a project provides the
same source.

The fixture caller takes `ReviewedScalar::handoff()` and passes its invocation,
placement, and typed requirement as a unit to the trusted submission owner.
If joining against an already prepared row, `handoff_for` compares the full
`Invocation` and `TaskPlacement`, returning the owner's view on exact equality
or refusing without an unpinned fallback. It does not authorize execution of
separately supplied source. The offline example sends only the first two
fields through today's `SqliteTaskStore::submit_placed` on a fresh private
database: exact replay succeeds, changed placement conflicts, and reopening
shows one ready invocation. The positive example does not start a worker.
The refusal example changes source, identity, definition, input/output pins,
loss policy, or placement, and rejects attempts to introduce a pin into the
project wire plan.

The native writer for the proposed format must consume all three fields from
the same handoff, convert the class and digests to the reviewed candidate
representation, and thread that value through `prepare_bound_submission`.
It must not submit an unpinned row first or provide a way to attach the pin
later. Keep exact equality checking of the optional pin in the same active
transaction as insertion and duplicate detection. No such writer, worker
activation or pinned persistence is enabled here.

```sh
TMPDIR=/tmp/opencode cargo test --offline --locked -p flow-cli --bin flow-local \
  runner::placement::runtime_requirement::tests
```

### SQLite format candidate — not enabled

The two existing producers closest to this seam are **not** a trusted pair:
the configured preview runner submits the proposed graph and registers the
cohort in `configure_local_preview` before starting the workers;
`ObservedInterpreter::capture` runs inside runtime code and has no link to
that transaction or to a launch assigned to one of those incarnations.
The named SDK submission has authenticated construction evidence, but does not
submit this class of placed task. Leave all three paths without relocated-class
pins. In particular, do not let the preview submitter fill a relocated-class
worker observation for each slot, even
if it can see the approved runtime manifest or can probe its own interpreter.

The smallest proposed format change is two nullable columns:
`invocation.runtime_requirement` and `worker.runtime_observation`. Each is a
nullable `BLOB` constrained to 65 bytes when present: class tag `1`, the
32-byte image SHA-256, then the 32-byte tree SHA-256. A nullable field on each
existing row avoids a second lookup key and prevents multiple pins on that row.
The invocation field must be null when `placement` is null. Both fields are
insert-only in native commands; no backfill or update command. Since native
open checks the exact SQLite schema, this proposes a coordinated format
increment from 70 to 71 (number subject to integration), not a runtime probe
for optional columns. No migration is proposed. An inactive copy retains both
rows, but a fresh deployment incarnation makes all old worker observations
ineligible. The invocation's requirement survives unchanged.

The proposed call path for review is confined to an owner-private SQLite
inspection candidate. Do not hand its database or its returned incarnations
to the ordinary runner: current claims do not enforce retained runtime pins.

1. **Plan before selecting a worker.** A trusted planner owns an approved
   mapping from exact executable definition and task binding to this reviewed
   release runtime. It verifies the bounded scalar/no-extra-dependency class
   from authenticated executable evidence, then hands off the already-bound
   `Invocation`, `TaskPlacement`, and requirement together. A private
   `submit_placed` variant threads this through `prepare_bound_submission`.
   Insert with the invocation in the existing active `BEGIN IMMEDIATE`
   transaction. Duplicate success requires equality of the optional pin in
   addition to the existing invocation/binding checks: neither a pinned nor
   an unpinned replay can fill, replace or strip it. Leave the trigger
   catalog's separate invocation insert unpinned.
2. **Measure on the worker host.** Replace the private launcher example's
   fresh-insert stand-in with a native consumer of its registration intent.
   In `register_worker_in_transaction`, write the measured parts with the
   active deployment and newly allocated incarnation in the same worker
   insert. Return that incarnation directly to the pending launch; never
   accept an existing incarnation as a destination for the measurement.
   Ordinary registration and configured preview keep passing no observation.
3. **Read the exact pair.** In `explain_retained_placement`, read the
   requirement on the exact retained placed invocation and the observation on
   the same `(deployment, incarnation)` row that supplies the slot. Compare
   only supported class and valid digests, in the existing snapshot. Keep a
   mismatch or unverifiable pin `Unknown` and keep the declared policy result
   independent. A worker in another deployment still fails the existing
   registration check (`Stale`); it does not supply evidence. A fresh
   registration of the *same slot* without its own measurement is valid
   registration but has runtime `Unknown`.

Before adopting this delta, wire the private launcher and planner handoffs above
to their respective native transactions. Do not substitute a general method
accepting raw runtime strings from a request. The first composed check should
use a private byte-only copy of the reviewed image and tree for that exact
invocation and the launcher-provided incarnation. No Python process or claim is
needed. Verify exact replay in both directions (including omitted versus
present requirement), a new unmeasured incarnation in the same slot, and
unchanged ready state, epoch zero and zero attempts after the read-only query.
The examples do not yet persist either pin or demonstrate a SQLite runtime
`Match`, and no format change or installed runner qualification is claimed.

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
