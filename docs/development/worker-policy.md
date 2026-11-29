# Task-group and hard worker eligibility

This is the pure Rust slice of R32-M1-04, implementing part of the adopted
[worker placement contract](../architecture/r3.2/WORKER-PLACEMENT.md). It is not
connected to a claim path or configurable from the CLI/SDK yet.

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

## Proposed transaction boundary (not implemented)

For both SQLite and PostgreSQL, the native claim command should resolve the
invocation's pinned definition and requirements from trusted state and check the
claiming incarnation against the active accepted logical-slot registration. Use
its accepted support/capability/profile revision and the current accepted
route/group revisions to evaluate the same hard predicate before any dispatch,
attempt, or protected admission is consumed. Policy activation must validate the
groups/routes and selectors of affected accepted profiles before publishing.

Build or cache the immutable compiled view keyed by its accepted policy revision
(covering the task catalog, routes and membership), and key any worker selector
cache by both policy and registration/profile revisions. Preparation or a local
candidate scan may happen before the transaction; the transaction must lock or
validate those authoritative revisions and the active incarnation in a way that
linearizes against policy activation and slot replacement. A snapshot read alone
is not sufficient if a conflicting update could commit before admission. A stale
view must refresh or reject, never authorize a claim. On success, record the
registration/capability, route and group revisions used as admission evidence in
the same commit as the ordinary native lifecycle checks and per-task claim.

An activation before admission affects queued eligibility without rewriting the
business definition or inputs. Activation after admission does not invalidate a
still-current completion grant; explicit revocation uses native recovery. Slot
replacement must stop old admissions and follow drain/recovery, not revoke
admitted tasks by changing their placement. None of these updates create new
repeat permission or clear holds. A later integrated slice needs races for
edits/claims and slot replacement, and needs to demonstrate that refusal consumes
no protected admission and that still-valid completions survive routine edits.

Focused behavioral tests: `cargo test -p flow-core --test worker_policy --locked`.
