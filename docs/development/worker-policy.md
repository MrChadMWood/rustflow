# Task-group and hard worker eligibility

This implements part of the adopted
[worker placement contract](../architecture/r3.2/WORKER-PLACEMENT.md): the pure
Rust predicate in `flow_core::worker_policy` and its use by the execution
engine's claims on a [shared deployment](../runbooks/shared-deployments.md#which-worker-runs-which-task).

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
their pinned definitions and capabilities. An indivisible MultiAsset function
is one task, routed once; there are no selectors for its outputs. Consumers
take their own route regardless of which worker produced their inputs.
Routing recovery work never authorizes repeating the protected business
operation. Non-execution control commands and task readiness/recovery remain
separate from these predicates.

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

## Shared deployment policy

`flow_engine::eligibility` assembles the predicate's inputs from rows read in
the claim transaction and adds owned domains and soft preference:

- the task's declarations fixed at submission (`@task(requires=...,
  groups=...)`, stored in `invocation.placement`);
- the worker's accepted capability document (`rflow worker --capability`,
  `--pool`, `--allow-task`, `--allow-group`, `--exclude-task`,
  `--exclude-group`, `--role`, `--max-wall`, `--max-items`; one
  `capability` row per revision, and a changed capability is a new worker
  incarnation);
- the current published `PolicySpec` (`rflow policy publish`): `groups` with
  `tasks` and `children`, `group_routes` and `task_routes` (`pools`,
  `workers`, `prefer`), `strict_routes` and `domains`.

Publication validates the whole document before it writes anything: unknown
group references and cycles, ambiguous inherited routes (`AMBIGUOUS_HARD_ROUTE`),
inherited preferences that disagree without a task route
(`AMBIGUOUS_PREFERENCE`), a preference outside `1..=86400000` ms or with no
pools or workers (`INVALID_POLICY`), and overlapping domains
(`DOMAIN_OVERLAP`). Each publication is the next generation with its own
revision digest; republishing the same document with `--expect-generation`
replays.

### Claim guards

`flow_engine::decide::GUARDS` evaluates, in order, deployment and worker,
run and invocation state, deadline, dependencies, eligibility (guard 5),
owned domain (guard 6), budgets, input availability, write scopes and the
once admission. `rflow tasks explain` and `rflow workers inspect` run the same
guards without claiming and give stable codes: the hard reasons
(`missing_capability`, `outside_allow_list`, `explicitly_excluded`,
`pool_not_routed`, `worker_not_routed`, `queue_not_served`,
`unsupported_definition`, `role_not_held`) and the refusals (`worker_draining`,
`worker_exited`, `not_domain_owner`, `not_preferred`, ...). `tasks explain`
judges only live workers (`flow_engine::worker_live`: not exited and seen
within `WORKER_LIVE_MS`); the others of its page are returned as
`TaskExplanation::ignored` (`ignored_workers`, reason `exited` or
`expired`).

### Logical slots, heartbeat and exit

Store format 222 adds `worker.named` and `worker.exited_at_ms` (with the
partial index `worker_open_slot` on `logical_id` while it is absent).
`Engine::register` takes a `Registration` whose incarnation comes from
`Engine::new_incarnation`, so a registration whose commit is unknown is
repeated as is and answered again. A `named` registration (`rflow worker
--logical-id`) reads the open named incarnations of its slot under the
deployment lock: a live one that is not draining refuses it with
`WORKER_SLOT_LIVE` before anything is written (WORKER-PLACEMENT section 3,
WP14); a draining live one does not block; one that is no longer live is
recorded exited in the same commit (`Registered::retired`). `replace`
drains the named incarnation in that commit, the explicit takeover.
Automatically named workers (no `--logical-id`) hold no slot.

The runtime worker loop calls `Engine::heartbeat_worker` every
`WORKER_HEARTBEAT_MS` (5 s; also while an external maintenance step runs),
raising `last_seen_at_ms` on the database clock; `WORKER_LIVE_MS` is six
heartbeats. However the loop ends (drained, idle exit, bound, attempt
limit, settled, interrupted or failed) it calls `Engine::exit_worker`
(best effort; the heartbeat expires otherwise). A loop that finds one of its
own leases ended before it renewed it (not capped at the task deadline, not
already refused or given up) overslept it: it was stopped or starved, and
another process may already act on what it held. From then on it writes no
liveness, neither heartbeat nor exit record, so a returned stale owner
changes no stored state (the paused-worker fault lane) and its registration
expires by the heartbeat window. Guard 1 refuses an exited
worker (`worker_exited`), `claim_maintenance` gives it nothing and `domains
assign` refuses it (`WORKER_NOT_ADMITTING`); its attempts keep their fences.
The loop treats a registration recorded exited by another as drained. An
exit is not a drain: `workers.reap` still reads only the drain and
`last_seen_at_ms`.

Soft preference ranks only the hard-eligible workers. A hard-eligible worker
that is not preferred is refused `not_preferred` until the task has been
ready for `fallback_after_ms` on the database clock (ready is the later of
the invocation's `not_before_ms` and its predecessors' acceptance); after
that any hard-eligible worker may claim it. The fallback never reaches a
worker outside the hard route (WP03).

An owned domain names its member tasks. `rflow domains assign NAME --owner
INCARNATION` checks that the worker can run every policy-level member
(`DOMAIN_WITHOUT_COMMON_PROFILE`) and writes the next domain generation;
`release` leaves the domain unowned, and its tasks wait. Guard 6 admits a
member only to the current owner. A reassignment does not revoke an attempt
already admitted: it finishes, or is lost at lease expiry, under its own
fence, and a returning stale owner admits nothing of the domain (P37).

### Roles and bounds

`WorkerProfile` carries `roles` and `bounds`, read from the capability
document's `"roles"` and `"bounds"` keys (absent: every role, no bound).
Roles route work; they are not isolation.

- `Roles` holds the declared names (`tasks`, `automation`, `retention`,
  `history`, `lineage`, `catalog`, `maintenance`, `maintenance:KIND`, `all`)
  or none for the default. `tasks()` gates task claims: guard 5 adds
  `Ineligibility::RoleNotHeld` (`role_not_held`) for a worker without it, so
  `tasks explain` names the worker and the reason, and a claim writes
  nothing. `maintenance(kind)` holds when a declared name covers the kind
  directly, by its family (`maintenance::role_family`; `workers.reap` is
  `retention`) or through `maintenance` or `all`.
- `flow_engine::maintenance::refusal(profile, settings, kind)` is the
  maintenance role guard: `role_not_held`, `strict_requires_declared_role`
  (with `MaintenanceSettings::strict`, a worker with the default roles holds
  no job) or `capability` (an unreadable document). `claim_maintenance`
  reads the worker's capability in its transaction and considers only the
  held kinds; `workers inspect` reports each kind with the same reason.
- `Bounds { max_wall_ms, max_items }` are read by the runtime worker loop:
  on reaching one it stops claiming even while work is ready, drains and
  exits `Exit::Bounded`. `max_items` counts task claims and maintenance
  steps and caps `MaintenanceSettings::batch`.
- `Roles::narrow` and `Bounds::narrow` apply command-line flags over a
  profile: a role not held or a larger bound is an error
  (`WORKER_PROFILE_WIDENED`), never a widening.

### Transactional order and the admission record

Policy publication and domain assignment lock the deployment row
exclusively; a claim holds it shared, so each claim sees one whole policy
generation and one domain generation (P36). The admission writes
`attempt.placement`: the worker's capability revision, the policy
generation and revision, and the domain name and generation. An attempt
admitted under an earlier generation completes under its own fence (WP08).

### Coverage

- conformance:
  `a_named_slot_refuses_a_second_live_incarnation_until_exit_expiry_or_replace`
  in `crates/flow-engine/src/conformance.rs`, and
  `crates/flow-engine/src/conformance/eligibility.rs` on the
  memory, SQLite and PostgreSQL stores (including the soft-preference case
  and `claims_and_placement_writes_have_one_transactional_order`), the role
  cases `a_worker_without_the_tasks_role_never_claims_a_task_and_is_explained`
  and, in `conformance/maintenance.rs`,
  `a_worker_claims_only_the_maintenance_its_roles_hold` and
  `with_strict_maintenance_only_a_declared_role_claims_a_job`;
- runtime: `roles_route_work_and_bounds_stop_claiming_while_work_is_ready`
  in `crates/flow-runtime/tests/exec_cases`;
- installed: `tests/installed/shared_deployment_eligibility.py` (hard
  routes, explain and inspect, drain, nested and overlapping groups, a
  MultiAsset task, membership updates under running workers, a capability
  change by `--replace`, a logical restart with a returning stale domain
  owner and a preserved hold, project worker profiles with
  `--profile-name` on PostgreSQL and SQLite, and named slots and liveness:
  `WORKER_SLOT_LIVE`, exits on SIGTERM, `--idle-exit` and `--max-wall`
  leaving `tasks explain`, and a killed incarnation expiring and retired by
  the next start),
  `shared_deployment_workers.py`, `worker_roles.py` (roles, bounds,
  narrowing and `rflow run --target`), `shared_deployment_control.py` (group
  expansion, hard pin, preference, reassignment, publish-versus-claim race,
  cancellation and holds, stale owner after a partition) and the
  `shared_deployment_modes.py` measurement
  ([benchmark](../../benchmarks/shared-deployment-modes.md)).

