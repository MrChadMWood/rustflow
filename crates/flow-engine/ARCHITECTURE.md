# The execution kernel

`flow-engine` is the task lifecycle, written once. It has no SQL and names no backend; it
runs over the row interface of `flow-store-api`, whose `ARCHITECTURE.md` states what a
backend must provide. This is the product's execution path: `flow-runtime::exec` drives it
from a worker, and the shipped `flow-local` binary reaches it through
`flow-cli/src/bin/local_preview/engine.rs` (`run`, `resume`, `runs`, `inspect`/`explain`/
`cancel --run`), `deployment.rs` (`deploy`, `worker`, `workers`, `maintenance`) and the
other `engine_*` modules beside them. A plan still goes to the frozen route-based stores
only while `engine::legacy_facets` names one of its facets.

```
submit ──► claim ──► (renew)* ──► complete ──► settle
 plan      guards     fence        envelope     recover_expired / cancel
```

| File | Owns |
| --- | --- |
| `src/lib.rs` | `Engine<S>`: one method per command; transaction plumbing only |
| `src/decide.rs` | The pure decisions: guards, admission, `next_state`, dependant evaluation, recovery, cancellation |
| `src/protect.rs` | Write scopes, once admissions, holds and the five resolution actions: what admission reserves, what an outcome releases, and `decide_resolve` with the one audit-record encoding |
| `src/trigger.rs` | The trigger rules over predecessor outcome counts |
| `src/retry.rs` | Retry policy: classification, backoff, jitter, maximum delay |
| `src/plan.rs` | `PlanSpec` (the kernel's view of a plan), `RunRequest`, `Limits`, validation with diagnostics |
| `src/envelope.rs` | The outcome envelope, its digest, keyed instances (`SLOT@KEY`), empty slices and the output contract check |
| `src/assets.rs` | Recorded assets (G-04): a task's asset declaration (`TaskAssets`: asset to slot, declared checks), its validation, and the `materialization` and `check_result` rows an accepted success writes in its own transaction |
| `src/order.rs` | Claim guard 9: the stored gate (`GateSpec`), plan validation of `requires`, the subjects' standings from one claim's context, evaluation, settlements and the `order_decision` row; `decide_mark`, the pure decision of an operator mark |
| `src/sources.rs` | Sources: `SourceSpec` (`PlanSpec.sources`: the parameter and optional name of a task's `source()` default), the derived `source` write scope, the claim's `Grant` (revision and cursor), the completion check and `CaptureMutation` of an `Envelope.capture`, the poll facts `covered` and `changed`, and the operator commands `list_sources`, `show_source`, `source_polls`, `reset_source` |
| `src/streams.rs` | The ordered streams' operator commands: `list_streams`, `show_stream` (units, live occupants with the order leaf a claim would evaluate, marks), `mark_stream` (`start`, `pass`) and `schedule_tick_context`, the run context of a manual run at one tick |
| `src/evidence.rs` | The evidence kernel, pure: facts (`succeeded`, `materialized`, `checked`, reserved `covered`, `changed`, `consumed`, marks `seeded`, `passed`), requirements over them, the expression grammar, Kleene truth and the explained `evaluate` over one cut's subjects (a whole asset or one partition slice with its partition status, and `deps` over a slice's inputs); triggers and claim guard 9's gates (`src/order.rs`) share it |
| `src/destination.rs` | A lineage or history destination's applied location (`Location`): an absolute directory, or an S3 bucket, prefix, endpoint, region and credentials reference (`S3Location`) |
| `src/history.rs` | `history.export`: the applied history destination (`HistoryExport`) a claim carries, the destination refusal, and where a removed run's archived manifest is (`Engine::history_archive`) |
| `src/observed.rs` | Observed schemas (G-05): the bounded reader of an encoded `arrow/1` IPC stream's schema and record batch headers and an `npy/1` header (never a value buffer), the canonical schema body and digest, and the `observed_schema` and `output_schema` rows an accepted success writes under `generate.observed-schema` |
| `src/lineage.rs` | `lineage.emit`: the applied lineage destinations and settings (`LineageEmit`) a claim carries, and the destination refusal |
| `src/lineage_import.rs` | `lineage.import`: the applied `lineage.imports` (`LineageImports`) a claim carries, how a record is split and classified (`records`, `classify`), its projection, and what an import's occurrences claim (`claims`: runs, jobs, datasets, edges, current facets), never native authority |
| `src/limits.rs` | Named limits: a limit's definition as a project resource, guard 7's evidence (`ClaimNamed`), the reservation rules of every way a dispatch ends, the waiter wake, and the limit reports |
| `src/consumers.rs` | Consumers: a consumer port's policy and validation (`INVALID_CONSUMER`), guard 8's selection at first admission and its reuse across retry, deferral and recovery (`Delivery`, the operation identity), confirmation, void and keep for every way a dispatch ends (`follow`), the `consumed` unit fact, registration at project apply, and the `rflow consumers` reads and operator changes (`reprocess`, `skip`) |
| `src/retention.rs` | Run retention: the applied `runs` policy, guards and rules per run, the `retention.runs` step, explain, pin and unpin |
| `src/values.rs` | Value retention, the orphan sweep and plan retention: policies, the `retention.values` step, sweep pages, `StoreAgain`, restore |
| `src/project.rs` | Project desired state: the plan document, apply, registered-flow submission and the applied maintenance settings; `project/automation.rs` the automation actions and the timezone pin, `project/partitions.rs` the `partition_domain` actions |
| `src/partition_domains.rs` | Partition domains as deployment state: the definition document and its parse into `flow_core::slices::Domain`, `Engine::change_membership` with the shared in-transaction `membership_mutations`, and the domain reads (`list_partition_domains`, `show_partition_domain`) |
| `src/automation/` | Automation: `mod.rs` the evaluation and dispatch commands and the one `match` on kind, `schedule.rs` schedule ticks and policies, the operator skip and the next ticks, `operator.rs` pause and resume, `admit.rs` the bounded admission and coverage every paged automation shares, `backfill.rs` backfill campaigns, `slices.rs` partition campaigns: the slice scan, chunks, status reprocess and coverage by slice, `condition.rs` trigger conditions, `slice_condition.rs` their read of partition slices (partition statuses, `deps` inputs) before the write, `sensor.rs` sensor evaluations and their acceptance with the evaluator task's outcome, `recovery.rs` recovery evaluators: the hold scan and the acceptance of an evaluator's action through `protect::decide_resolve`, `retention.rs` the `retention.automation` policy, step and explain and the cursor-based `RUN_EXPIRED` test (`spent`), `started.rs` the parsed run context a run an automation started carries (`StartedBy`, read by lineage, catalog and history). Tick arithmetic (cron, `every`, the civil gap and fold rule) is `flow_core::tick` |
| `src/conformance.rs` | The backend conformance suite (feature `conformance`); `conformance/protected.rs` holds the protected-path cases, `conformance/assets.rs` the recorded-asset cases, `conformance/observed.rs` the observed-schema cases, `conformance/schedules.rs` the schedule tick and dispatch cases, `conformance/schedule_operations.rs` the schedule operator cases, `conformance/sensors.rs` the sensor cases, `conformance/recovery_evaluators.rs` the recovery evaluator cases, `conformance/gates.rs` the claim guard 9 cases, `conformance/order.rs` the ordered-task cases, `conformance/partition_completion.rs` the completion-with-partitions cases, `conformance/partition_status.rs` the partition status, slice rerun and fresh-run selection cases, `conformance/partition_backfills.rs` the partition campaign and partition necessity cases, `conformance/condition_slices.rs` the trigger conditions over partition slices, `conformance/streams.rs` the stream operator cases, `conformance/limits.rs` the named-limit cases, `conformance/consumers.rs` the consumer cases and `conformance/faults.rs` the fault corpus |

Identity and receipt types (`Fence`, `InvocationId`, `Completion`, `Receipt`, `Recovery`,
`Cancellation`, `RunCancellation`, `Rejection`, `LossPolicy`) and `blob_digest`,
`valid_key`, `valid_digest` are the existing ones from `flow-model`.

## Commands

Every command is one short transaction, except `submit` and `cancel_run`, which are a
sequence of bounded ones. An `Engine` handle pins the deployment incarnation it opened;
every write through a handle whose incarnation is no longer the active one is refused
with `Rejection::Inactive`.

| Command | Result | Notes |
| --- | --- | --- |
| `submit(plan, request)` | `Submitted { run, revision, replayed }` | Validates, then writes `Limits::submit_page` invocations per transaction and seals on the last page. The run key is the run id; without one an id is generated. Same key and content replays or continues an interrupted submission; anything else is `Conflict`. |
| `claim(worker, selector, lease)` | `Option<Admission>` | Walks candidates in `(not_before_ms, run, task)` order and stops at the first one not yet due. The walk is a sequence of bounded transactions (`claim_page`); `None` means the whole walk found nothing this worker may run now. |
| `claim_page(worker, selector, lease, from)` | `ClaimPage::{Claimed, Empty, More(cursor)}` | One transaction of that walk, strictly after `from`: at most `Limits::claim_scan` candidates examined and `Limits::eligibility_scan` passed in place. `More` means the page's budget ran out first, never that nothing is claimable. |
| `renew(fence, lease)` | new lease end | Never beyond the absolute deadline. |
| `complete(envelope)` | `Receipt` | Fence check, contract check, attempt outcome, acceptance, outputs, recorded materializations and check verdicts, event, dependants: one transaction. |
| `defer(deferral)`, `checkpoint(id, epoch)` | `Deferred { writer, commit, wake_at_ms }`; a stored checkpoint row | A fenced dispatch ends cooperatively with a committed checkpoint and a wake time. See "Checkpoints and deferral". Replays by commit id and whole content. |
| `return_unavailable(fence, reports)` | | A worker hands back an admitted attempt whose body did not start because committed input bytes were missing or corrupt. See "Outputs and input availability". Idempotent per fence. |
| `release_unstarted(fence)` | | A worker releases an admitted attempt whose lease ended before it started the body. The one write accepted past a lease: checked, in its own transaction, against the fence being the invocation's current running attempt (no recovery, hold or later claim settled it), not against the lease. The attempt ends `failed` with class `never_started` and no commit; the invocation is `ready` at the same epoch (`cancelled` when cancellation was requested), with no hold, retry or loss policy; reservations, the once admission and limit slots are released as after a body that did not start. Otherwise `Stale`. Idempotent per fence. |
| `restore_input(commit, slot)` | whether an open record was cleared | Records that the caller verified the bytes present again. |
| `unavailable_inputs(after, limit)`, `output_heads(commit)` | open unavailability records in key order; output rows without values | Read-only. |
| `recover_expired(id)` | `Recovery` | `RetrySafe` returns to `ready` and releases its scopes; otherwise `held`, with a `hold` row and its reservations kept as `held`. |
| `holds(after, limit)`, `hold(id, epoch)` | open holds in key order; one hold with its reservations, resolutions and the protection rows overlapping its scopes | Read-only. |
| `resolve(request)` | `Resolved { record, replayed }` | Records one operator action on one hold. See "Holds and resolution". |
| `cancel(id)`, `cancel_run(run)` | `Cancellation`, `RunCancellation` | An intent and a truthful per-task result. |
| `propagate(steps)`, `reconcile(after)` | | Bounded control work. |
| `lookup`, `outputs`, `expired`, `explain`, `events`, `now_ms` | | Read-only. |
| `plan_document(revision)`, `run_summary(run)` | stored plan bytes; run row and invocations per state | Read-only, no locks. What a worker needs to load a revision's code and to know a run is settled. |
| `rerun(plan, request, rerun)`, `preview_rerun(plan, rerun)`, `run_link(run)`, `binding(run, task)` | `(Submitted, RerunDecision)`; the decision without writing; the stored link and decision; one bound invocation | A linked run: see "Linked runs". |
| `claim_maintenance(worker, kinds, lease)`, `renew_maintenance(fence, lease)`, `complete_maintenance(fence)`, `maintenance()` | `Option<MaintenanceClaim>`; new lease end; `MaintenanceStep`; `MaintenanceStatus` | Engine maintenance: see "Maintenance jobs". |
| `plan_project(desired)`, `apply_project(document, actor, source_ref)`, `project_status()`, `submit_flow(name, request)`, `applied_maintenance()`, `applied_worker_profile(name)` | `ProjectPlan`; `Applied`; `ProjectStatus`; `Submitted`; `MaintenanceSettings`; a capability document | Project desired state: see "Project plan and apply". |
| `automation_work()`, `evaluate_automations(limit)`, `dispatch_requests(limit)`, `automation_pass(limit)` | `AutomationWork`; `Evaluated`; `Dispatched`; `AutomationPass` | Automation: see "Automation". |
| `create_backfill(spec)`, `pause_backfill(name)`, `resume_backfill(name)`, `cancel_backfill(name, runs, reason)`, `repair_backfill(name, key)`, `show_backfill(name, after, limit)`, `backfill_due(name)`, `submit_flow_revision(flow, revision, request)` | `Created`; the row; the row; `Cancelled`; `Repaired`; `BackfillView` with coverage and outcome; `BackfillDue`; `Submitted` | Backfill campaigns: see "Backfills". |
| `plan_slices(plan, request)` | each partitioned task's `TaskSlices` | Partitions dry run: see "Partitions". |
| `deactivate`, `activate` | | Activation assigns a fresh incarnation. |
| `validate_restore()`, `activate_restored()`, `deployment_active()` | `RestoreReport` | Restore of an inactive copy: see "Restore". |

`Error::CommitUnknown` means the backend could not tell whether the commit took effect.
For a completion, call `lookup(commit)`; for the idempotent commands (`defer` among
them), call them again.

## Claim guards

`decide::GUARDS` is the fixed order; `claim` acts on the first answer that is not `Admit`
and `explain` reports every answer from the same functions. Present now: 1 deployment and
worker, 2 run and invocation state, 3 deadline, 4 dependencies, 5 hard eligibility, 6 owned
domain, 7 budgets (the active-run limit of the run's flow, the run's `max_running`, then
the named limits the task is a member of), 8
input availability, 9 evidence and order, 10 write scopes, 12 once admission. Guard 11
arrives with its facet and slots into the same table. A guard is `fn(&ClaimContext) ->
Verdict`; what it needs must be in the context.

Guard 9 (`src/order.rs`) reads the invocation's stored gate
(`invocation.gate`: `{}`, or the canonical `{"order": ORDER, "requires": GATE}` with either
key: `requires` from `PlanSpec.requires`, which the local preview lowers from the wire
task's `gate`, the canonical form of `rflow._order.gate`; `order` from `PlanSpec.order`,
lowered from the wire task's resolved `order`) and `ClaimContext.gate`, which the engine
fills: `Tx::load_gate` for the order's stream leaf and for asset subjects (whole asset;
pending while a write scope reservation covers it) and `Tx::load_asset_records` for each
commit a task or asset subject names. The local preview admits `order` and `gate` only on
plans it sends to the execution engine; on an old route they are refused with
`ORDER_NOT_ADMITTED`. A task subject must be a predecessor edge of the task
(`GATE_UNKNOWN_TASK` otherwise; malformed gates are `GATE_INVALID`); its facts come from the
predecessor's accepted outcome. The gate is the evidence kernel's Kleene `all`/`any`/`not`
over leaves `{task|asset, is, otherwise: wait|skip|fail}`; the decisive leaf picks the
response. Unknown (pending, held, not read) always waits (`Wait::Gate`); false waits, or
settles without a dispatch: `skip` to `skipped` with failure `gate_unsatisfied`, `fail` to
`upstream_failed` with `gate_failed`, at an unchanged epoch. A refusal at guard 9 reserves no
scope and consumes no once admission. A `ready` invocation whose gate waits is parked:
`not_before_ms` moves to now plus `Limits::gate_recheck_ms` (10 s by default), and it counts
toward `eligibility_scan`, not the claim scan. Each admission or settlement writes one
`order_decision` row (`admitted` at the new epoch, `skipped` or `failed`) with the bounded
explained gate tree; a wait writes none. `explain` reports the tree as `Explanation.gate`, and `Explanation.hazard` names `ORDER_WAIT_WITH_RUN_LIMIT` when guard 7 holds the run for its flow's limit while more `ready` gated invocations of the flow wait than the run's own.

An ordered task (`PlanSpec.order`, `order::OrderSpec`) adds the leaf `{previous: STREAM, is,
otherwise}` before its declared gate (both under `all`). Submission resolves once, before the
first page, the unit each ordered task occupies (`order::units`): the stream is the declared
one or `task:FLOW.TASK` of the run's registered flow (`ORDER_STREAM_REQUIRED` without one);
the position is the UTC key `YYYYMMDDTHHMMSSZ` of `run.context.scheduled_at` (`by:
interval`, the predecessor `interval.start`'s key) or the context's `key` as written (`by:
explicit`, only `after: recorded`; a run covering several positions lists them as `keys`,
taken ascending and distinct); a run without one is `ORDER_POSITION_MISSING`. A `unit:
strict` task (the default) occupies one position, so a run covering several is
`ORDER_UNIT_GROUPED`; a `unit: group` task occupies all of them, at most `order::MAX_GROUP`
(`ORDER_GROUP_TOO_LARGE`), and is never once-only (`ORDER_WITH_ONCE_GROUP`, a plan
diagnostic). A linked run's task inherits the units of its parent's same task (its stored
gate and `order_member` rows), so a repair occupies the positions it repairs. The first
position, the predecessor, the unit kind and a group's last position and size are stored in
`invocation.gate`; each page writes, last (lock 9), its `order_member` rows (one per
position), the absent `order_unit` rows ascending and the absent stream of a declared
`start`. Guard 9 reads only the predecessor of a group's first position, and its decision
evidence names the group (`group: {last, members}`); the group's own members are not read,
because their order is the task's. A project apply creates the absent stream of each applied
flow's ordered task with the declared start, else the derived `tasks.T.order.start` value,
else the creating apply's instant; a stored start is operator state, and a differing
declared start is the plan warning `ORDER_START_DIFFERS`.

The leaf's standing (`order::standing`), in order: a stream with no start waits
(`no_start_boundary`); a predecessor before the start, or none, admits (`start_boundary`);
unit facts satisfying `requires` admit, even while the unit re-runs; an occupant not
terminal waits (`pending`, `held` for a hold); a predecessor nobody requested waits
(`missing`) whatever `otherwise` says; otherwise it is false. `after: previous` reads the
exact predecessor position, `after: recorded` the nearest earlier unit row. Facts are
written by `order::accept` in the transaction of every accepted success: `Engine::complete`
(including a reconciliation a recovery evaluator applies) and `Engine::resolve`'s
`reconcile_completion`, which builds its own acceptance rather than sharing
`decide_complete`'s. It locks each occupied unit (`Tx::lock_order_unit`, ascending),
replaces the facts only for a newer `(accepted_at_ms, commit)` (every member of a group
receives the one success's facts, with `grouped` set), keeps marks, and wakes up to
`order::WAKE_LIMIT` ready occupants of later positions; the wake is a hint and the park
recheck the guarantee.

Operator marks (`src/streams.rs`, `Engine::mark_stream`; `order::decide_mark` decides) are
`order_mark` rows with an audit digest over the namespace, stream, position, action, value,
actor and explanation. `start` sets `order_stream.start` (creating the stream); the start in
effect replays and a superseded one is `ORDER_MARK_SUPERSEDED`. `pass` adds the fact `passed`
to one unit (creating a unit nobody requested, keeping its evidence), once per unit
(`ORDER_UNIT_PASSED`; the identical pass replays); a stream with no row is
`ORDER_STREAM_UNKNOWN`. The mark facts `passed` and `seeded` satisfy every requirement, and
acceptance keeps them. A pass locks its unit first (lock 9). Either wakes the waiting
occupants after the position. A mark touches no hold, scope reservation or once admission,
so guards 10 and 12 still decide a successor; an `evaluator:` actor is refused
(`RESOLUTION_ACTOR_RESERVED`). `schedule_tick_context` gives a manual run the context a
schedule's run of one tick carries (`scheduled_at`, `interval`, `key`, `civil`) with
`schedule` and `params`, and no `automation`, so `StartedBy` attributes it to no
automation; `SCHEDULE_NOT_FOUND`, `SCHEDULE_FLOW_MISMATCH` and `SCHEDULE_NOT_A_TICK` refuse.

Guard 7 reads `ClaimContext.run_limit`, which the engine fills (`runs.rs`) for a run whose
`run.flow` names a flow with an applied `max-active-runs`: `Tx::load_run_admission` counts
the flow's active runs that have started or were created before the run. A run that holds
an attempt is admitted; another waits (`Wait::RunLimit`) while that count reaches the limit.
Under a write transaction the backend first takes the flow's admission anchor (PostgreSQL:
an advisory transaction lock that a claim only tries, `Wait::RunLimitBusy`; SQLite: the
single writer), so two claims of one flow are ordered. A waiting run's other tasks at the
same `not_before_ms` are skipped by the discovery cursor, so a wide waiting run never fills
the claim scan, and a waiting run counts toward `eligibility_scan` like a parked wait, not
toward `claim_scan`: any number of runs waiting behind a started run leave its next tasks
claimable (the conformance case with 100 waiting runs).

Guard 7 then reads `ClaimContext.limits` (`src/limits.rs`): the named limits
the task is a member of, each with its `slots` and the reservations other invocations hold
in it. A limit is a project resource of kind `limit` (`slots`, `rate`, `burst`, `jitter`,
`groups`, `tasks`; one of `slots` and `rate` is required); an apply
also writes its `named_limit` row, which is all a claim reads. Members are `FLOW.TASK`
names and task groups as placement defines them (`eligibility::memberships`: the groups the
plan declares for the task, the policy groups that list it, and their ancestors). No plan
names a limit, so attaching one changes no plan revision.

The claim fills the limits last and decides twice: `ClaimNamed::fill` runs only once every
other guard admits, so a candidate that waits on a gate, a scope or a once admission takes
no slot and no limit lock. Under a write transaction `Tx::load_limit_slots` takes lock 11
(the `named_limit` row) of each member limit in ascending name order and never waits for
it: a limit another transaction is deciding is `Wait::LimitBusy` and the candidate is
passed over. An admission inserts one `limit_reservation` per limit and names the limits in
the attempt's admission record (`limits`, present only when non-empty), so the transaction
that ends the dispatch knows them without a read. A member with no free slot is
`Wait::Limit` with the limit and its holders; a `ready` or `retry_wait` one is parked like
an ordered task: a `limit_waiter` row (its `parked_at_ms` is its place in the wake order
and survives a wake) and `not_before_ms` moved `Limits::limit_recheck_ms` ahead, so waiters
never fill the claim scan. A deferred member re-entering holds its own slot (its own
reservations are not counted against it). Whenever a claim took a limit lock and did not
admit, it commits what it wrote and continues in a new transaction, so lock 11 is never
held while the claim waits for another lock. A deployment that never had a limit reads no
limit row: `deployment.limits`, which the first `named_limit` insert sets in its own
transaction, is in the deployment row every command already loads, and `ClaimNamed::fill`
and `settle` return before any read while it is unset.

Guard 7 decides each limit in a fixed order: pause, slots, rate. The rate is one stored
time, `named_limit.next_unit_ms`, read under lock 11 and compared with the store clock of
the claim. With `interval` the period divided by the count (rounded up to a whole
millisecond), a unit is due at `next_unit_ms - (burst - 1) * interval`; an admission
writes `max(next_unit_ms, now) + interval + jitter` (`LimitMutation::Spend`, in the
admitting transaction), so an idle limit saves up at most `burst` units, a clock that
steps back shortens no wait, and any window holds at most `burst + window / interval`
admissions. Jitter lengthens the interval by a share of `jitter` percent of it that a
SHA-256 of the limit, run, task and epoch fixes (`limits::spent`). A unit is spent only by
an admission: a member with no free slot waits for the slot (`Wait::Limit`) and the rate
is not looked at. A member with no unit is `Wait::LimitRate` and is parked at its own due
time (`LimitMutation::Queue`): `not_before_ms` is the due time plus one interval for each
live waiter ahead of it in park order, so waiters are offered in order, one each interval,
and nothing polls. A release wakes nobody of a limit without `slots`.

`Engine::pause_limit` and `resume_limit` write `named_limit.paused_until_ms` (the largest
integer for a pause with no end) and `pause` (when it began and the reason) under lock 11
(`LimitMutation::Pause`). A paused limit admits no member (`Wait::LimitPaused`, parked
until the pause's end, or `Limits::limit_recheck_ms` ahead when it has none); a resume
clears both columns and wakes every waiter. The pause is not part of the definition: an
apply keeps it, as it keeps `next_unit_ms`. A candidate that is deferred and finds its
limit paused or without a unit is not parked; the scan reaches it again.

A completion whose failure class is `throttled` (`limits::FAILURE_THROTTLED`, the body
raised `rflow.local.Throttled`; its `Status::Failed.retry_after_ms` is what the service
asked for, part of the outcome digest only when present) is decided by the limits its
dispatch held, read from the attempt's admission record (`limits::throttle`, no read in a
deployment without limits or for any other class). `decide::next_state` then ignores the
task's own retry policy: each limit's `on-throttle` policy (`named_limit.on_throttle`, a
`RetryPolicy`; 20 waits from 30 s doubling to an hour with a quarter of jitter when the
project declares none) must admit one more wait, and the wake is the latest of their
backoffs and of `now + retry_after_ms` (`Next::ThrottleWait`). The invocation goes to
`retry_wait` with `retries_used` untouched; the wait is one `limit_throttle` row
(`LimitMutation::InsertThrottle`), so `throttles_used` is the row count of the task, and
the row keeps the wake that `Engine::complete_wake` returns for the accepted commit and
for every replay of it. Each of those limits is paused until the wake
(`LimitMutation::Throttle`, under lock 11, ordered before the release's wake by
`limits::last`; the pause record names the invocation; a pause that ends later, or has no
end, is kept), so guard 7 admits no other member meanwhile and parks them until the pause
ends. A policy with no wait left, or a wake at or after the deadline, makes the failure
final with `failure = throttled`; a once task whose body started is `held` as after any
failure. Both pause the limits for `retry_after_ms` when the task gave one. A `throttled`
failure of a dispatch that held no limit follows the task's own retry policy (the CLI
lowers an authored `retry` to the classes `retryable` and `throttled`, and also
`source_superseded` on a task that captures from a source), with
`retry_after_ms` as a floor on the wait, and spends a retry.

An `Admission` names the limits its dispatch holds (`Admission.limits`, `limits::Held`):
a limit with `slots` 1 with the `Pace` (interval, jitter, burst) by which its one holder
may spend further units itself, any other as shared. The body does that on its own
monotonic clock (`rflow.local.limit`), with no store traffic. `Envelope.paced` and
`Deferral.paced` say how long before the report the body spent its last unit of each such
limit (`Paced`, digested only when not empty), and the completion or deferral transaction
moves the limit's stored time from `now - age + 1 ms` (`limits::paced`,
`LimitMutation::Pace`, a blind write under lock 11 ordered before the limit's pause and
wake by `limits::last`). A worker that stopped the body, or got no reply, reports age 0. A
`retry_safe` loss and the resolution of a hold write the same from their own time
(`limits::unknown`, `unknown_held`), since nothing says what the lost body spent. An
envelope without `paced` writes nothing more than before, and a deployment without limits
reads and writes nothing.

`Engine::run_due` is what a worker that awaits one run (`ExecOptions::await_run`, set by
`rflow run --target T FLOW`) reads before an idle exit: the earliest `not_before_ms` after
now of the run's `retry_wait` and `deferred` invocations and of its `ready` ones that have
a `limit_waiter` row. A `ready` invocation parked for a gate or a missing input is not
counted, and neither is one parked for a limit paused with no end or whose every slot a
recovery hold retains: those limits are returned by name (`paused`, `held`).

A reservation follows its dispatch as a write-scope reservation does (`limits::release`,
`retain`, `resolve`): released on success, final failure, a retry wait, a return and a
`retry_safe` loss; kept across a deferral; `held` with the recovery hold of a lost or
cancelled dispatch, and released by any resolution but `abandon` (`HoldDetail.limits`;
`release_exclusion` applies while either a scope or a slot is retained). Each release
appends one `LimitMutation::Wake` per limit, moved after every other write of the
transaction (`limits::last`): it takes lock 11 waiting, then makes the oldest un-woken
waiters claimable now, as many as there are free slots and at most `order::WAKE_LIMIT`.
Because a parking claim holds lock 11 until its waiter row is committed, a wake cannot
miss it. An apply that changes a definition wakes every waiter of the limit (its members
may have changed); one still bounded is parked again in its place. Retiring a limit (a
plan forces `retire` for a limit the project no longer declares) leaves the row `retired`:
it bounds nothing. Lowering `slots` admits nothing until fewer are held and stops nothing.
`Engine::named_limits`, `named_limit` and `limit_waits` are the reports.

Guards 5 and 6 read `ClaimContext.placement`: the worker's capability document (by the
revision on its row), the current `route_policy` generation with its `task_group` rows, and
the `domain` rows. The engine loads them once per claim transaction, after the backend took
the deployment lock shared; policy publication, domain assignment and capability changes
take that lock exclusively, so each claim sees one generation of each (`P36`). Their refusals
(`Refusal::Ineligible`, `Refusal::NotDomainOwner`) are per task, as is guard 8's
`Refusal::InputUnreachable`, which reads the same capability document: an untargeted claim passes
the candidate over (bounded per transaction by `Limits::eligibility_scan`; the claim goes
on in the next page) and a targeted claim returns
`Error::Refused` with nothing written. `eligibility::evaluate` is the only implementation;
`explain`, `explain_task` and `inspect_worker` call it too. The attempt row records what
admitted it (`attempt.placement`).

Guards 10 and 12 read `ClaimContext.scopes`. The backend returns it empty; for an
invocation that declares scopes the engine fills it with `Tx::load_scopes`, which also
takes the scope locks. A claim never waits for a scope lock: a scope another transaction
holds is `Wait::ScopeBusy` and the candidate is passed over.

Guard 8 reads `ClaimContext.inputs`, filled the same way with `Tx::load_inputs` for the
commits of succeeded data predecessors and of bound asset inputs: output rows without their
values and the unavailability records of those outputs. It also reads
`ClaimContext.asset_inputs` (`partition::admit::fill`, see [Partitions](#partitions)).

Guard 4 evaluates the trigger rule over every first edge (`binding = 0`) except those of
kind `asset`: an `asset` edge only orders, so it keeps a task the rule would admit pending
(`Wait::Predecessors`) until its producer is terminal and counts for nothing else
(`decide::readiness` over the claim's edges; `decide::counted_readiness` over the counts).

### Incremental readiness

A waiting task does not re-read its predecessors to decide readiness. Its invocation row
carries `PredecessorCounts` (`predecessors_open`, `_succeeded`, `_failed`, `_skipped` over
its non-asset first edges, and `predecessors_ordering`, the asset edges whose producer is
not terminal), and each first edge records the outcome it was last counted as
(`edge.seen`: `open`, `succeeded`, `failed` or `skipped`; `failed` covers `failed`,
`upstream_failed` and `cancelled`). The counts always equal the sum of `seen` over the
edges.

- Submission counts every edge `open`, except a linked run's bound and skipped
  predecessors, which start `succeeded` or `skipped` (`link::initial_outcome`).
- An `expansion` edge counts as its producer until the producer succeeds and for
  nothing afterwards. The sealing inserts each join's edges to the children `pending`
  (counted nowhere); every readiness load of a dependant returns its `pending` edges
  besides the one from the settling task (partial index `edge_pending`), so the first
  one counts them, before the producer's own edge can let the join go. The completion
  that seals overlays the children on the joins it loaded and writes the sealing
  first, so it counts them itself.
- When a predecessor's state changes, `advance_dependents` loads, for each waiting
  successor, its counts and the one edge from that predecessor (`Dependent.edges`), moves
  that edge from `seen` to its current outcome with one `Mutation::CountPredecessors`
  (guarded by the counts it read), and decides from the counts
  (`trigger::decide`). The completion does this inline within `Limits::fanout`; above it
  a `propagation` page does it later, again for the one predecessor.
- `reconcile` (`Tx::load_waiting`) loads every edge of a waiting invocation and moves
  each one whose `seen` disagrees with its predecessor's state, so it repairs counts a
  lost propagation hint left behind. Moving an edge is idempotent: a later propagation
  for an edge already counted finds `seen` current and writes nothing.
- A run with an N-predecessor join therefore reads N edges of it in all, and each
  completion reads one edge of each waiting successor. Terminal states are final within
  a run (a rerun is a new linked run), so no edge moves back from a terminal outcome.

Counts and `seen` are written only under the waiting invocation's own row lock (lock 4
for its own submission, lock 6 for a dependant), so they add no lock to the order.

A `Wait` writes nothing. A `Settle` (deadline passed, trigger rule can no longer be met)
commits a terminal state without running user code. A `Refuse` is `Rejection::Stale`,
except `Refusal::InputUnreachable`, which only passes the candidate over for this worker.

## Outputs and input availability

A task declares any number of output slots. An envelope carries one `Output` per produced
slot, each `Value::Inline(bytes)` or `Value::External(ArtifactRef)`. The worker encodes a
value once and decides the placement (`flow_artifacts::place`): at most
`Limits::inline_bytes` stays in the `output` row; a larger value, up to
`Limits::object_bytes`, is made durable in an artifact store first and the row carries
only `store`, `size` and `digest`. The engine never touches an artifact store. All
outputs of a success commit with its acceptance or not at all, and the outcome digest
covers each slot's contract, size, digest and placement, so a replay is decided from
retained metadata.

Guard 8 looks at the accepted output each data edge binds:

- an open `input_unavailable` record for that output is `Wait::InputUnavailable` for every
  worker;
- an external value in a store the asking worker did not register (capability key
  `artifact_stores`) is `Refusal::InputUnreachable` for that worker only; the invocation
  stays `ready` for a worker that can read it.

A worker that was admitted and then finds the bytes missing or corrupt calls
`return_unavailable`. In one transaction the engine opens (or reopens) the record keyed by
`(commit, slot)`, ends the attempt as `failed` with class `input_unavailable` and no
commit, returns the invocation to `ready`, writes one `input_unavailable` event and
settles the attempt's scopes as a failure whose body provably did not start. No outcome is
accepted, no retry budget is used, and the producer's acceptance and rows are untouched.
The invocation is then dispatched to no one until `restore_input` records a verification.
A store that merely does not answer is not a fault and is never recorded.

## States

`waiting, ready, running, deferred, retry_wait, succeeded, failed, skipped,
upstream_failed, cancelled, held`. Terminal for dependants: `succeeded, failed, skipped,
upstream_failed, cancelled`. `held` is not terminal.

- `ready` is a durable projection. It is written when the run seals (tasks without
  predecessors), by the completion that decides it, by `propagate`, or by `reconcile`.
- `retry_wait` and `deferred` with `not_before_ms` reached are claimable as they are;
  there is no separate transition back to `ready`.
- A failure with retry budget left ends the attempt with its commit id and moves the
  invocation to `retry_wait`. Only a final outcome writes `acceptance`.
- `failed` with `failure = "deadline"` and epoch 0 never ran.

## Checkpoints and deferral

A task that declares `TaskSpec::checkpoint` (the codec contract digest of its checkpoint,
stored in `invocation.checkpoint`) may end a dispatch with `Engine::defer` instead of
`complete`. A `Deferral` carries the fence, a commit id, `delay_ms`, the codec contract
and the checkpoint as a `Value`: inline up to `Limits::inline_bytes`, or a reference to
bytes the worker already made durable in an artifact store, exactly like an output. In
one transaction the engine checks the fence and lease as a completion does, ends the
attempt as `deferred` with the commit id and the deferral digest, inserts one immutable
`checkpoint` row keyed `(run, task, epoch)`, moves the invocation to `deferred` with
`not_before_ms = now + delay_ms` on the backend clock, and writes one `deferred` event.
Nothing is accepted, `retries_used` does not change and no dependant moves.

- **Refusals leave the dispatch live.** `Invalid`: a delay of 0 or above
  `Limits::defer_ms` (30 days by default), or a malformed checkpoint. `Conflict`: the task
  declared no checkpoint, the codec contract is not the declared one, or the wake would
  be at or after the absolute deadline. `Stale`: the fence is not the live one.
- **Replay is by commit id and whole content**, as for a completion, and at any later
  time: the identical deferral returns the stored wake time and writes nothing, any
  difference is `Conflict`. A deferral's commit id never names an outcome (`lookup`
  returns `None`, a completion with it is `Conflict`).
- **Re-entry is a claim.** A due `deferred` invocation is a claim candidate like a due
  `retry_wait` one and passes the same guards. The admission of an invocation that ever
  deferred carries its latest committed checkpoint (`Admission::checkpoint`, the row with
  the greatest epoch) and `Admission::checkpoint_contract`; this also holds for a retry
  after a failed re-entry and after a hold was resolved. A `deferred` invocation without
  its checkpoint row is `Corrupt`, never a cold start. A body may defer again; each
  deferral is a new row and earlier rows are never rewritten.
- **Guard 8 covers the checkpoint.** An external checkpoint in a store the asking worker
  did not register is `Refusal::InputUnreachable` for that worker only.
- **Deadlines are absolute.** A deferral cannot move the deadline; a deferral still
  waiting when it passes is settled `failed`/`deadline` by guard 3 at the next claim,
  without another dispatch.
- **Lost dispatches.** `LossPolicy::Hold` holds a lost re-entry like any dispatch.
  `RetrySafe` on a checkpoint task permits re-entry only: a lost dispatch returns to
  `ready` when a committed checkpoint exists and is `held` when none does (a lost first
  segment is never started again on its own). A task without a checkpoint declaration
  keeps the plain `RetrySafe` rule.
- **Cancellation.** Cancelling a waiting deferral settles it `cancelled`
  (`CancelledBeforeDispatch`: the last dispatch ended under its own fence, the re-entry
  was never dispatched) and releases its reservations. The ended attempt and its
  checkpoint are not rewritten. Cancelling during a re-entry is the dispatched rule.
- **Scopes.** Write-scope reservations stay `reserved` across the wait and are carried
  into the re-entry; they are released when the invocation settles. `once` together with
  `checkpoint` is refused at validation (`CHECKPOINT_WITH_ONCE`): a once admission
  permits one dispatch.

## Scopes and once admission

A task may declare `writes`: scopes `(kind, name, slice)` with kind `asset` or `resource`;
an empty slice is the whole name. A capturing task (`PlanSpec.sources`, see "Sources")
also holds a derived scope of kind `source` on its source name; it is never declared. Two scopes overlap when kind and name are equal and
either slice is empty or both are equal. `once: true` makes every asset scope of the task
a once target. Both are stored on the invocation row and are part of the plan revision
only when present.

- **Guard 10.** An active (`reserved` or `held`) reservation of another invocation on an
  overlapping scope is `Wait::ScopeReserved`. Admission releases the invocation's own
  carried reservations and inserts one reservation per scope at the next generation of
  its `(kind, name)`. Exclusion is deployment-wide, across runs.
- **Guard 12.** A once admission that is not `void` on an overlapping asset scope is
  `Wait::OnceAdmitted`, for every writer of that target, once-only or not. The one
  exception is the owner's own admission carrying a recorded repeat authorisation, which
  the claim consumes. A completed admission is history and is never refunded: a new run
  of the same target does not run again.
- **Outcomes.** Success releases the reservations and completes the admission. A failure
  whose envelope says the body did not start releases them and voids the admission, and
  the retry policy applies. A failure of a once task whose body may have started moves
  the invocation to `held` (reason `accepted_failure`) whatever retry budget is left; its
  attempt keeps the commit id, so the completion still replays.
- **Plan validation** refuses malformed or unsorted scopes (`INVALID_WRITE_SCOPES`), `once`
  without an asset scope or a consumer port (`ONCE_WITHOUT_TARGET`), asset scopes on a
  once consumer task (`ONCE_CONSUMER_TARGETS`), `once` with `RetrySafe`
  (`LOSS_RETRY_SAFE_WITH_ONCE`) and two once tasks of one plan on overlapping targets
  (`ONCE_TARGET_OVERLAP`).
- **Consumer tasks.** A once task with a consumer port has no once admissions:
  its once targets are its `admitted` applications, which already outlive the attempt and
  are never selected by another invocation. Submission gives every consumer task a
  whole-asset write scope on each unpartitioned asset it records (`consumers::target_scopes`),
  so guard 10 lets one invocation at a time write the target and a held one keeps it. A
  hold leaves the applications `admitted`; `release_exclusion` frees only the scope;
  `authorise_repeat` keeps the selection and operation identity; `established_non_start`
  voids them (`not_started`, pending again); `abandon` records them `skipped`
  (`abandoned`); `reconcile_completion` takes a consumption result instead of a value
  (`consumers::reconciliation`: every port confirmed whole with the receipt and changed-row
  count, every plain slot `unchanged`, commit digest over the fence and the result), so
  the completion confirms the applications as a success does.

## Holds and resolution

Every transition to `held` writes one `hold` row keyed `(run, task, epoch)` with its
reason (`prior_dispatch_unresolved`, `cancelled_after_admission`, `accepted_failure`), for
tasks with and without scopes, and keeps the dispatch's reservations as `held`. Nothing
leaves `held` except through `resolve`. A request names the hold, an actor, an explanation
and one action; the record's digest covers all of it (`protect::record_digest`, the only
encoding). The identical request replays its record; a different request for an action
already recorded is `Conflict`; a missing or closed hold is `Stale`.

| Action | Needs | Effect |
| --- | --- | --- |
| `reconcile_completion` | evidence, the retained success envelope under the held attempt's fence | Accepted exactly as a live completion: acceptance, outputs, event, dependants, reservations released, admission completed. No second dispatch. Refused for an accepted failure. |
| `established_non_start` | evidence | The dispatch never started its body: attempt expired, reservations released, admission void, invocation `ready` (or `cancelled` when cancellation was requested). Refused for an accepted failure. The engine cannot check the claim; it records who made it. |
| `release_exclusion` | evidence, active reservations | Releases the reservations at new generations. The invocation stays `held`, nothing is dispatched and the once admission stays. |
| `authorise_repeat` | the exact risk text `REPEAT_RISK` | The invocation returns to `ready` for one dispatch. Its exclusion is carried to the new epoch as `held`, so only the repeat can take the scopes; the admission is marked authorised and the next claim consumes the mark. Refused after cancellation. |
| `abandon` | | The invocation becomes `cancelled` and dependants settle. Reservations stay `held` and the hold stays open until a `release_exclusion`; non-start, repeat and reconciliation are refused afterwards. |

The hold closes when it no longer decides anything: when the invocation left `held` and no
reservation of the dispatch is active.

**Epoch.** The epoch is the fence generation of an invocation. Each dispatch advances it,
and so does each resolution that returns a held invocation to `ready`. A later hold of the
same invocation therefore has its own key and its own events; the epoch is not a count of
dispatches.

## Linked runs

`rerun` is `submit` with a parent run (same deployment) and a selection: seed tasks, a
downstream closure flag and an upstream closure flag (`link::Rerun`). The first submission
page loads the parent (run, stored plan, every invocation with its accepted success and
that success's outputs) and decides per task of the new plan (`link::decide`, pure):

- **run**: seeds; with `downstream`, every dependant of a seed; every task whose
  `(definition, inputs, output_contract)` or edge list differs from the parent's, or that
  the parent lacks, and every dependant of such a task, selected or not; with `upstream`,
  each unselected predecessor of a re-executed task that cannot be bound, transitively.
- **bind**: an unchanged task with no re-executed ancestor whose parent outcome is an
  accepted success with every declared output present, of the declared contract and intact
  (size and content digest equal the recorded ones; an external value is read back in its
  artifact store through the `ArtifactCheck` given to `Engine::verify_artifacts_with`, and
  is not intact when the engine has none or the store cannot confirm it). The invocation is written
  `succeeded` with a `binding` row naming that acceptance's commit; for a parent that bound
  the task itself, the original commit and run. Claim contexts read a bound predecessor's
  acceptance as the invocation's own, so dependants receive the exact retained receipt as
  input evidence and read its outputs by commit. Nothing is copied.
- **skip**: everything else (`skipped`, failure `not_selected`).

Refusals, all before anything is written: `RERUN_UNKNOWN_PARENT`, `RERUN_PARENT_UNSEALED`,
`RERUN_EMPTY_SELECTION`, `RERUN_UNKNOWN_TASK`; `RERUN_UNCERTAIN` for a re-executed task
whose parent invocation is not terminal (live, waiting or held work); `RERUN_ONCE_ONLY` for
a re-executed once-only task that the parent admitted; `RERUN_MISSING_PREREQUISITE` for a
re-executed task with an unselected predecessor that cannot be bound, unless `upstream`
approves the expansion (`RERUN_INPUT_EXPIRED`, with the value retention policy generation,
when the predecessor cannot be bound because its value expired). The decision is stored with the run (`run_link`, immutable): every
continuation page, a continuation after a crash and a replay use it, so a parent that
changes meanwhile does not change a submission in progress. The run key and the canonical
request are the idempotency key; a different request or plan under the key is `Conflict`.
The parent's rows are never written. A request without a context carries the parent's
`run.context` and its digest as the linked run's own (`Engine::rerun`), so the run's
admissions read the parent's tick, key, parameters and exclusions; an ordered task's units
are inherited from the parent's `order_member` rows either way (`order::inherit`).

**Exclusions** (`run.context.exclude`, a list of task names, part of the run's identity
because it is in the context): `RunRequest::excluded` parses it (`INVALID_RUN_CONTEXT`
when malformed). `link::excluded` is the excluded tasks and every transitive dependant
of them (`EXCLUDE_UNKNOWN_TASK` for a task the plan lacks, `EXCLUDE_EMPTY` when nothing
would run). A fresh run with one is decided by `link::exclude` (pure, no parent): those
tasks are `skipped: not_selected`, the rest run; `submit_linked` writes that decision
through the same initial-state path as a rerun's, without a `run_link`. A rerun whose
context carries one is narrowed by `link::restrict`: an excluded task (or dependant) it
would re-execute is skipped instead. Only automatic backfill writes it, for
`backfill: false` tasks.

**Selection** (`run.context.select`, `{"tasks": [..], "assets": [..]}`, part of the run's
identity; a fresh run's `selection`): `RunRequest::selected` parses it
(`INVALID_RUN_CONTEXT` when malformed). A fresh run with one is decided by `link::select`
(pure): the seeds (named tasks and the producers of named assets) run (`selected`) with
their transitive `after` predecessors (`upstream`); every other task is `skipped:
not_selected`. An asset input is not followed: guard 8 reads the stored records, and a
skipped in-run producer does not hold its consumer (`link::initial_state`). An exclusion
then narrows it (`link::restrict`). Refusals: `SELECT_UNKNOWN_TASK`,
`SELECT_UNKNOWN_ASSET`, `SELECT_EMPTY`. A linked run ignores a carried `select` (its rerun
selects). `rflow run --asset KEY` writes it.

**Partition reruns** (`Rerun.partitions`): a selection document that becomes the
child's `context.partitions` (`Engine::rerun`, which canonicalizes it and recomputes the
digest; part of the canonical `run_link.request`). The child is pinned at the parent's
revisions, and `partition::check_within` refuses a domain or slice outside the parent's
selection with `RERUN_PARTITION_OUTSIDE_PARENT` (also `preview_rerun`). `link::decide`
compares each task's slice digest, so a narrowed task re-executes on the subset, a task
whose slices do not change binds, and a slice left out keeps the parent's record.

## Expansions (keyed children)

REVISED-PLAN §6.1: "Dynamic mapped children receive stable mapping identities and immutable
expansion manifests. A crash while publishing an expansion cannot create untracked children
or silently duplicate admitted branches." One mechanism serves it: a
task's accepted success may *expand* a template into child invocations of the same run.
Children are ordinary invocations from then on; nothing else in the lifecycle is special.

**Plan** (`PlanSpec.expand`, absent when empty so other plans keep their revision):
template name to `ExpandSpec { over, task, inputs }`. `over` is the producer, a task of the
plan; `task` is the template, a whole `TaskSpec` whose `after` names only the producer (a
`data` edge delivers the producer's value to every child, a `control` edge only orders);
`inputs` are the names every row gives a value for, which the engine stores and the
worker checks. A template is not an invocation: submission writes none for it. A producer
feeds one template. A task that joins the children declares an `expansion` edge to the producer
(`EdgeKind::Expansion`, no slot or parameter): "after the producer and every child it
seals". Authoring stays one line (`rflow run FILE --keyed-child LEAF`,
`keyed_child="leaf"`): the template is derived from the leaf function's signature.

**Identity.** A child of key `K` is task `TEMPLATE:H`, `H` the first 32 hex digits of
`sha256("rustflow/expansion-child/v1\0" + NFC(K))` (`expansion::child_task`). It depends
on the template name and the key only, never on the order, the position or the values
of the discovery, so a producer that discovers the same keys in another order on a later
attempt names the same children. Plan validation reserves the form: no task or template
name ends in `:` and 32 hex digits.

**Seal.** The producer's success envelope carries `expanded`: the template and its keys
(NFC, unique, ascending, each 1 to `expansion_key_bytes` = 256 bytes, at most
`Limits::expansion_children` = 1024). The worker derives them from the body's result
(`flow_runtime::exec::expansion`: a JSON list of `{"key", "inputs"}` rows); a result it
cannot expand (not such a list, two keys equal after NFC, a row whose inputs are not
exactly the template's, too many rows) is the attempt's failure `expansion_invalid`, and
nothing is sealed. A child's body receives the inputs of its own row, found in the
producer's retained value by the child's task key and passed byte for byte. The completion transaction that accepts the
success (`complete`, and `resolve` with `reconcile_completion`) also writes, through
`expansion::Sealing`:

- one `expansion` row (`run`, `producer`, `template`, `commit_id`, `children`, `manifest`,
  `sealed_at_ms`): the immutable manifest, canonical JSON `{KEY: CHILD TASK}` ascending by
  key. Insert-only, primary key `(run, producer)`; removed with its run;
- one `invocation` per key, copied from the template (definition, inputs, slots, retry,
  loss policy, queue, trigger rule, deadline bounded by the run's), `ready`;
- the template's edges for each child, and one `control` edge from each child to every
  task that holds an `expansion` edge to the producer.

There is no state in which the outcome is accepted and the children are not: a crash
before the commit leaves an unaccepted attempt (the producer's own loss policy decides;
a repeated discovery names the same children), a crash after it leaves every child, and
a replay of the commit writes nothing. A success of a producer without a well-formed
`expanded` for its template, or one from any other task, is `Conflict`. Discovery is
never repeated after the seal: the children read the producer's retained value through
their `data` edge like any dependant (guard 8 input availability applies; an expired or
missing value holds or fails the child, it does not rediscover).

**Joins.** The producer's invocation stores the template it expands
(`invocation.assets.expands`, written by submission). `decide::readiness` counts an
`expansion` edge as its producer until the producer succeeds and ignores it afterwards:
from then on the join's trigger rule reads the children. The completion that seals
overlays the new children (`ready`) on the producer's loaded dependants before it
advances them, so a join never becomes ready in the sealing transaction; an expansion of
no children is a join over nothing, ready under every rule. A failed, skipped or
cancelled producer counts as that predecessor state.

**Everything else is the ordinary lifecycle.** A child is claimed through the same
guards, retried by the template's policy, held or dispatched again by its loss policy,
cancelled with its run, bounded by the run's deadline and concurrency, explained by
`explain`, and exported by history as any invocation. Limit and task-group membership
reads a child as its template (`expansion::template_of`). The run's outcome counts
children like any task, and the seal adds them to `run.tasks`
(`Mutation::InsertExpansion`), so the count is the run's invocations.
`Engine::expansions` reads a run's manifests (the report's `keyed_children`).

**Refused** (`INVALID_EXPANSION` at validation unless noted): a template with
predecessors other than its producer, `once`/write scopes, a checkpoint, assets,
partition ports, a gate, an order, a source or a consumer port; inputs that are not
distinct ascending names; a template or task named like a child; a second template over one producer; an `expansion` edge to a task
that expands nothing, or beside another edge to the same producer; an evaluator plan with
one. A linked rerun of a plan with an expansion is refused with
`RERUN_EXPANSION_UNSUPPORTED` (inheriting a parent's manifest is not built); a run is
continued with `resume`, and a child that failed is retried there.

## Run context

`RunRequest.context` is an optional document stored as `run.context`, immutable: what a
schedule, sensor or manual submission says about why the run exists (design: automation
key, interval, upstream event, parameters, cursor). The engine never interprets its
fields, except `exclude` and `select` (above) `partitions` (the run's selection, see "Partitions") and `partition_revisions` (`{DOMAIN: revision}`, the revisions a partition campaign pinned; `partition::context_revisions`). Rules (`plan::context_diagnostic`, checked by `validate` before anything is
written):

- it is canonical JSON of an object (keys sorted, no whitespace, `crate::project::canonical`
  of itself), at most `CONTEXT_BYTES` (4096) bytes: `RUN_CONTEXT_TOO_LARGE` over the bound,
  `INVALID_RUN_CONTEXT` otherwise. `context_document(&Value)` canonicalizes and checks one;
- `RunRequest.parameters` is then `context_digest(context)`
  (`blob_digest("rustflow/run-context/v1\0" + context)`), or `INVALID_RUN_CONTEXT`.
  `RunRequest::with_context(run, context)` builds such a request. A request without a
  context keeps its free parameters digest;
- the context is part of the run's identity: the same run id with another context, or
  without one, is `Conflict`, and replay needs the same one (`submit_linked`). An
  automation's payload conflict (same key, other payload) is this comparison.

`Admission.context` carries it to every attempt of the run, retries and re-entries
included; the Python worker passes it to the child as `"run"`, where
`rflow.local.run_context()` reads it. `Admission.flow` (`run.flow`) and the fence's run,
task and epoch go to every attempt as `"identity"`, read through the same call, with a
context or without. Task code that does not call it declares nothing.

## Partitions

`PlanSpec.partitions` (`partition::PlanPartitions`, absent when empty so an unpartitioned
plan keeps its revision) names the domains the plan uses by key-space definition
(`DomainSpec`: `time` (`TimeSpec`), `static {keys}`, `dynamic {}`, `multi {dimensions}`),
binds each partitioned asset its tasks touch to one domain with an extent
(`AssetPartitionSpec {domain, extent: ExtentSpec {start, end, exclude, include_open}}`, keys,
not instants), and declares per task only what code cannot express (`TaskPorts`: input ports
`{parameter, asset, mapping?, missing, from?}` and output ports `{mapping?, reported}`). The
arithmetic is `flow_core::slices`; `partition::validate` (part of `plan::validate`) checks
shape only: names, dimensions and bindings to declared domains, ports of plan tasks on
outputs the task materializes (`INVALID_PARTITIONS`). An evaluator plan has none.

A run's selection is `context.partitions` (`{DOMAIN: {"keys": [..]} | {"range": [F, L]} |
"all"}`), part of the run's identity like the rest of the context. Submission, first page,
before anything is written:

1. reads each domain row and binding without a lock (`partition::Snapshot`, its own read
   transaction; readers take no lock);
2. `partition::pin`: a registered domain is pinned at its current revision (a linked run
   copies its parent's revisions, and a run whose context has `partition_revisions` pins
   those, never above the current revision: `PARTITION_SELECTION_INVALID`) and its definition at that revision must equal the plan's
   (`PARTITION_DOMAIN_CONFLICT`), a registered binding must equal the plan's
   (`ASSET_PARTITION_CONFLICT`), a retired domain is `PARTITION_DOMAIN_UNKNOWN`. A direct
   submission (no flow) registers an absent dynamic, static or multi domain with owner
   `direct` at revision 1 as a project apply creates one (the definition document of
   `partition_domains`, its revision row, a static domain's keys as members of revision 1),
   so a later apply adopts it, and an absent binding (the extent as its document). A time
   domain needs its pinned calendar, so only a project apply registers it
   (`PARTITION_DOMAIN_UNKNOWN` otherwise). A project flow needs its domains and bindings
   registered by apply. The stored definition is compared by `DomainSpec::of_document`
   (calendar aside); a dynamic domain's members come from `change_membership`. Selecting a domain the plan
   does not use, or anything on an unpartitioned plan, is `PARTITION_SELECTION_INVALID`;
   the library refuses unknown keys and bad ranges; a selection over
   `Limits::port_slices` (4096) keys is `PARTITION_SELECTION_TOO_LARGE` (split with
   backfills). One `run_partition` row per domain the plan uses: revision, selection
   (`null` when unselected) and count;
3. `partition::plan_tasks`: each task that materializes a bound asset or declares ports,
   except the tasks a fresh run's decision skips (`not_selected` by `select` or
   `exclude`, which never run and derive no `asset` edge), gets its port slices (`ports::task_slices`, pure over the pins and membership at the
   pinned revisions, read through `StoreMembership`). Output slices are the selection in
   the asset's domain, or the one selected domain that maps onto it (declared or inferred
   mapping), within the extent; a `reported` output has none. Input slices are the union
   of the input mapping over the task's partitioned outputs (`from` names one), or, for a
   task with none, the selection mapped by `whole`, `all` or `latest`. A missing
   selection is `PARTITION_SELECTION_REQUIRED`; the cycle check over the plan's asset edges
   runs here. Every diagnostic refuses the plan.

Each partitioned invocation stores `TaskAssets.partitions` (`TaskPartitions`: its ports,
the bindings they name and the port-slices digest) in `invocation.assets`, and one asset
write scope per required output slice merged with the declared scopes
(`ports::merge_scopes`: a whole-asset scope absorbs its slices; more than
`MAX_WRITE_SCOPES` slices of one asset, or of the task, reserve whole assets). A
continuation page, also in a new call after a lost commit, plans from the stored pins
(`Pins::load`), so the requirements of every page are fixed at the first: membership
added later is seen by a fresh run only. `explain` recomputes `Explanation.partitions`
from the stored rows; `plan_slices` is the dry run (nothing written). A linked run
re-executes a task whose port-slices digest differs from the one its parent invocation
stored.

Readers (outside the engine): the shared snapshot carries the pins, the records
and the domains, so the catalog export (an asset's domain with its revision and a static
domain's keys, each slice's state, a value or accepted empty coverage, a run's selection
and an invocation's pinned input slices), the OpenLineage export (`rflow_partitions` on a
RustFlow run, one `rflow_slices` dataset per partitioned asset for the records an
acceptance wrote and the slices an admission pinned, and the declared ports in the static
events) and the history run manifests (selections, pins, per-slice records, and the
pinned domain revisions of each batch) read stored rows only; nothing is recomputed.

### Asset inputs (guard 8)

A task's input ports are admitted per slice at the run's pins (`partition::admit`). The
engine fills `ClaimContext.asset_inputs` for an invocation whose stored partition document
has input ports: when `Tx::load_asset_inputs` returns rows for it, those (`pinned`); else
each port's slices (`ports::task_slices` at `Pins::load`, or no domain for a plan whose
ports use none) resolved against the current records (`Tx::load_slice_records`, the newest
per key by `(accepted_at_ms, commit)` whatever run wrote it), as the rows an admission at the
next epoch would insert: `bound` (a value: commit, slot, source run), `empty` (an empty
record: commit and source run, delivered absent, not missing), `missing` (no record) or
`out_of_range` (outside the extent, no record read). A retired (`nonexistent`) slice is
still required. Time-domain slices carry their window. Records are immutable and read
without a lock; the invocation lock orders the pin.

At a first admission (not `pinned`) a `missing` slice decides by its port's `missing`
policy: `fail` (the default, which wins over a wait) settles the invocation `failed` with
failure `input_missing` (`FAILURE_INPUT_MISSING`) at an unchanged epoch, without user code
and with nothing pinned; `wait` is `Wait::InputMissing {parameter, asset, keys, count}`
(at most `MISSING_NAMED` keys), and a `ready` invocation is parked like a gate wait
(`Limits::gate_recheck_ms`); `allow` admits with the slice `missing`. A bound slice's
output is then checked like a data edge's: an open unavailability record is
`Wait::InputUnavailable` (predecessor `asset:ASSET`), an unreachable external store is
`Refusal::InputUnreachable`. The admission inserts one `asset_input` row per slice at the
new epoch (`PartitionMutation::InsertAssetInput`); a bound slice without its output row is
corrupt. Every later admission (retry, re-entry, recovery, resume) reads the pins back and
re-checks only availability and reachability, so inputs never move (S07): a newer record
is seen by a new run, or by a linked run's re-executed task, which resolves afresh.
`Admission.asset_inputs` (`AssetInput {parameter, asset, key, window, state, commit, slot,
source_run}`, port then key order) is what the worker delivers; `Explanation.asset_inputs`
and `asset_inputs_pinned` show the same, naming a required slice that has no record.
`Admission.output_slices` (`OutputSlices {asset, slot, domain, reported, slices}`, each
`OutputSlice {key, window}`) names the slices of each partitioned output port the attempt
produces, computed at the claim from the run's stored pins (`completion::stored`), so the
worker can tell the body which partitions to return.

`partition::plan_tasks` derives the `asset` edges (`partition::asset_edges`,
`Planned.producers`): a task gets one from every other plan task materializing an asset one
of its input ports reads, when the producer's output slices at the pins meet the port's
non-`out_of_range` slices (a `reported` output always meets them; a producer without a
partition document writes the whole asset), unless the task declares an edge from it. A
task never orders after itself. Declared and derived edges together must be acyclic
(`DEPENDENCY_CYCLE`). Submission inserts them (`EdgeKind::Asset`, no slot or parameter)
and starts such a task `waiting`; in a linked run it starts `ready` only when each producer
is bound or skipped (`link::initial_state`).

### Partition status

`Engine::partition_status` (`partition/status.rs`, one passive read) pages an asset's
slices at its domain's current revision and the database time (`Span`: all, keys, a range
or the last N members) and gives each a `Status`: `missing` (no record), `empty` (the
current record is accepted empty), `current`, `stale`, `in_progress` (an active
reservation of the slice, or an unfinished invocation of one of at most `OPEN_RUNS`
unfinished runs selecting in the domain requests it; `standing` keeps the status below)
or `unknown` (retired domain, the producing run or a record it pinned gone, its stored
ports no longer computing). Stale is per slice: the producing invocation's stored ports
map the slice to the input slices it read (`map_slices` at the invocation's pins), and
an `asset_input` row among them whose commit is not that slice's current record now
makes it stale (`changed` names each). A port mapping from the run's selection or a
`reported` output counts every slice it pinned. `rflow partitions status` prints it.

### Completion with partitions

A plan slot holding a partitioned asset is keyed: submission derives
`SlotContract.keyed` (`PlanSpec::stored_slots`), so authoring never declares it, and the
admission delivers it. `partition::validate` refuses a slot that says `keyed` without a
partitioned asset and a data edge binding a keyed slot (read the asset through an input
port). An envelope names a keyed value as the instance `SLOT@KEY`
(`envelope::instance_name`; `@` is in neither key charset) and lists slices it proves
empty in `Envelope.empty` (instances, `SLOT` or `SLOT@KEY`); a reported check carries
`partition` for a partitioned asset. The outcome digest covers both, and an envelope
without them keeps its earlier digest.

`partition::completion::prepare` (reads only) recomputes the invocation's slices from the
stored pins (`stored`, the same as `stored_slices`) and gives `assets::records` each
bound output's requested keys and order keys (`Recording`). Records then write one
`materialization` per reported slice, coverage `value` or `empty` (empty: slot `""`,
size 0, no output row), and one `check_result` per declared check per slice stored with a
value. Refused with nothing written (`Conflict`): a key outside the requested slices, a
requested slice of a required keyed slot reported neither as a value nor empty, a plain
instance of a keyed slot or a keyed one of a plain slot, an empty report of a slot holding
no asset, a verdict without its slice, over an empty slice or repeated. A `reported`
output port requests nothing: every key the body names must be in the domain at the
completion instant (a dynamic key may be new); `register_keys`, after claim guard 9's
order units (lock 9), locks each such dynamic domain (lock 10, ascending), makes the new
and retired keys members (`membership_mutations`, source `completion`, one revision per
completion) and patches the records' order keys to the members' ordinals, all in the
completion's transaction. At most `MAX_MEMBERSHIP_KEYS` new keys per domain per completion.
An empty record satisfies a task-success predicate, never a materialization one
(decision 9.3): claim guard 9 counts only `value` records. `slice_coverage(id)` reads
requested coverage (the stored slices) and actual coverage (the commit's records) apart;
`SliceCoverage::unfilled` lists requested keys without a record.

Worker wire: the worker must accept `SLOT@KEY` outputs for a keyed admission
contract and fill `Envelope.empty` and `ReportedCheck.partition` from the child reply;
the SDK needs an explicit empty sentinel so a recording task can complete a slice (or a
whole asset) empty instead of always materializing every declared key.

## Restore

A restore is a copy of an inactive deployment (`SqliteStore::restore_copy` is `VACUUM
INTO` a new file; `PostgresStore::restore_copy` copies every table into a new schema in one
snapshot; a database dump restored elsewhere is the same thing). The copy keeps the
inactive incarnation, so every write is `Inactive` until activation.
`validate_restore` reads every run and checks references: each succeeded invocation has its
accepted success (its own attempt's, or the bound one, whose `binding` row must agree with
the link decision) with complete outputs that are intact by the same check as binding
(inline rows by their bytes, external ones in their store); each running invocation has its running
attempt; each `deferred` invocation has its deferred attempt and the checkpoint that
attempt committed, with the same wake time, and the latest checkpoint of every unsettled
checkpoint task is intact (inline by its bytes, external in its store); each linked
run's parent exists. Partition and ordering rows are checked too: a run's partition selection
names an existing domain revision, its pinned input slices, order members and decisions
name invocations of the run, a bound input's commit exists or its run has a tombstone, a
gate naming a stream has its order member; a domain has no member above its revision, a multi domain's definition parses, a
multi domain's dimensions and every asset binding's domain exist, no record disagrees with
its asset's binding, an export watermark is at most its automation's evaluation, each
waiting invocation's predecessor counts equal the outcomes its edges record (`seen`), and
every order unit or mark names an existing stream, with a unit's commit existing or its
run tombstoned. It reports unsettled invocations with an
absolute deadline as cutoffs. `activate_restored` repeats the scan in its write
transaction and refuses on any problem (`RESTORE_REFERENCE`) or cutoff
(`RESTORE_ABSOLUTE_CUTOFF`: a restore never renews a deadline on another clock), then
records a fresh incarnation and settles every attempt that was running in the copy with
`decide::decide_restore_recover`, the ordinary recovery rule with the lease treated as
over (its fence belongs to an earlier incarnation and can never be presented again):
`RetrySafe` work returns to `ready` (a checkpoint task only when it has a committed
checkpoint), everything else is `held` with a hold row. A waiting deferral is not
touched: it keeps its state, its checkpoint and its absolute wake time, and is claimed
under the new incarnation when due. A waiting deferral with an absolute deadline is a
cutoff like any other unsettled invocation with one. Holds, once
admissions, reservations, retry budgets and deadlines carry over unchanged. Both commands
need the handle's pinned incarnation (`Stale` otherwise) and an inactive deployment
(`RESTORE_ACTIVE`). On `CommitUnknown`, reopen: an active, different incarnation means the
activation committed.

## Maintenance jobs

The engine's own housekeeping is a set of claimable jobs, one `maintenance_job` row per
duty and scope, seeded when the deployment is initialized. It is not a scheduler: a
serving worker (`flow_runtime::exec::ExecOptions::maintenance`, on by default in
`rflow worker`) claims one due job when it is idle and before it exits idle, performs one
bounded step and completes it. Nothing runs while no worker runs.

- **Claim.** `claim_maintenance(worker, kinds, lease)` picks, among `kinds`, the most
  overdue job (`due_at_ms` first, then kind and scope) that is due on the database clock
  and either `idle` or `leased` with an ended lease, raises its epoch and leases it to the
  worker. An empty `kinds`, an unknown or draining worker, or a worker of another
  deployment incarnation claims nothing. The lease and the epoch fence are those of task
  attempts: `MaintenanceFence { deployment, kind, scope, worker_incarnation, epoch }`.
- **Role guard.** In the claim transaction `claim_maintenance` reads the worker's
  capability, parses its `WorkerProfile` and keeps only the kinds its roles hold
  (`maintenance::refusal`): a declared role covering the kind, its family
  (`eligibility::role_family`: `retention` for `retention.*`, `artifacts.sweep` and
  `workers.reap`; `history` for `history.*`; `lineage` for `lineage.emit` and `lineage.import`; `catalog` for
  `catalog.export` and `contracts.generate`), `maintenance` or `all`; the default roles hold every kind unless
  `MaintenanceSettings::strict`. An unreadable capability holds none. `workers inspect`
  reports the same verdict per kind (`MaintenanceRefusal`: `role_not_held`,
  `strict_requires_declared_role`, `capability`). The task-side guard is
  `Ineligibility::RoleNotHeld` in guard 5 for a worker without the `tasks` role. Roles and
  `bounds` live in the capability document; neither is a table column.
- **Renew and complete** require the live lease of that exact fence: the job leased, the
  same epoch and owner, the lease not ended; anything else is `Rejection::Stale` and
  writes nothing. So a worker that stopped past its lease and continues later finds its
  completion refused once another worker claimed the job under a higher epoch, and also
  if nobody did.
- **Steps roll forward only.** A completion applies one step of at most
  `MaintenanceSettings::batch` items in the same transaction as the job update, returns
  the job to `idle` and records the cursor, the last success, the items of the step and
  their running total. A step that left work keeps the job due at once (`more`);
  otherwise it is next due one interval later. A failed or abandoned step changes
  nothing and the job is claimed again once its lease ends.
- **`workers.reap`** deletes `worker` rows that are drained, or unseen
  (`last_seen_at_ms`) for `MaintenanceSettings::worker_idle_ms` (a compiled default of
  one day), and that no attempt names and own no domain. The claimer never reaps itself.
  Its interval is a quarter of the idle age, at most an hour. `last_seen_at_ms` is set at
  registration and raised by claims and renewals at most once per eighth of the idle age,
  so an idle poll is not a write. The schema's `worker_no_delete` guard refuses the delete
  of a referenced registration on every backend; the step runs under the exclusive
  deployment lock, which orders it against claims and domain assignments. A live worker
  whose registration was reaped (it was drained) sees the missing row as a drain.
- **Kinds without a step.** Every kind of `MaintenanceKind::ALL` has a job row; a kind
  whose `implemented()` is false is never due in `MaintenanceStatus::claimable`, never
  picked and never claimed, and its epoch stays 0.
- **`retention.runs`** (`src/retention.rs`, operator guide `docs/guides/deploy/retention.md`)
  is claimable only while the applied `retention_policy/runs` has an explicit rule or an
  `expiring` tombstone exists. A step under the exclusive deployment lock either deletes
  at most `batch` rows of one expiring run in `RunTable` order (and, when they all fit,
  its run row and `SetTombstoneRemoved`, reporting the run as an item), or reads the
  policy again and marks the removable runs of one facts page `expiring`
  (`InsertTombstone`). Guards (unfinished, held or deferred task, open hold, active
  reservation, pin, retained linked rerun, no acknowledged history run batch holding the
  run's manifest while a history destination is applied, a terminal lineage event in no
  acknowledged batch while run events are emitted, a sensor's latest evaluator run, and
  `current_record` (the run holds the newest record of a slice; an explicit
  `keep-current: false` policy value opts out; project configuration does not expose it
  yet) and `pending_consumer` (an unfinished run without a tombstone pinned an
  input slice to one of its records, `asset_input` state `bound`)) keep a run, and the tombstone records
  the run's history batch (`archive_batch`); otherwise the explicit rules `keep-for`, `keep-last` and
  `failed.keep-for` are a union, and a run no explicit rule covers is kept. Its interval
  is `MaintenanceSettings::retention_interval_ms` (15 minutes). `explain_retention`,
  `pin_run` and `unpin_run` serve `rflow retention`; `run_summary` and the CLI read model
  answer a tombstoned run from its tombstone, and `submit`/`submit_linked`/
  `preview_rerun` refuse a tombstoned run id or parent with `RUN_EXPIRED`. While
  `retention_policy/plans` has an explicit rule, the job continues after its run pages
  with a plan phase (cursor `plans/…`) that deletes revisions only removed runs used.
- **`retention.automation`** (`src/automation/retention.rs`, operator guide
  `docs/guides/deploy/retention.md`) is claimable only while the applied
  `retention_policy/automation` has an explicit rule (`evaluations.keep-last`,
  `requests.keep-for`). Each step, under the exclusive lock, pages automations by name
  (JSON cursor) and removes at most `batch` rows: evaluations beyond the newest
  `keep-last` (never the latest, which the schema guards; while a history destination
  is applied, none above the automation's `exported_evaluation` watermark, which the
  history export's acknowledgement moves; without one the watermark is not read), and requests
  older than `keep-for` whose run row is gone. A request is kept while pending
  (`Keep::Pending`), while its run row exists (`RunExists`) or an upstream run it names
  does (`UpstreamExists`), while its automation is a live backfill (`LiveBackfill`), or by
  a kind rule (`kind_keeps`, the extension point of the sensor, condition and backfill kinds; `KindRule` keeps a schedule's
  operator skip of a tick ahead of its cursor, `schedule::skip_ahead`). An ended automation (retired,
  cancelled or completed) loses its requests, members and finally its row. Nothing the
  schema's delete guards refuse is attempted. `explain_automation_retention` serves
  `rflow retention explain-automation`. Once a schedule's requests are gone, a
  resubmit of run `AUTOMATION:KEY` for a tick at or before the cursor is refused with
  `RUN_EXPIRED` (`spent`, checked in `submit_linked`), so a removed tick cannot run again.
- **`retention.values`, `artifacts.sweep`** (`src/values.rs`, operator guide
  `docs/guides/deploy/retention.md`). Value retention expires values of finished runs under the
  exclusive lock (`ExpireOutput` plus an open `expired` guard-8 record carrying the policy
  generation); `values::asset_kept` keeps the value of an asset's current
  materialization (reason `asset`), lets a superseded one follow the value rules, and
  (`asset_bound`) keeps every value of a task with a write scope that records none; a
  value an unfinished run pinned as a `bound` asset input (`RunValue::consumed`) is kept
  (reason `pending_consumer`), and only that value: run retention's `pending_consumer`
  keeps the producer's run rows, not its other values. The sweep is external: the worker lists its publication store and
  calls `sweep_page` per page and `sweep_deleted` after deleting; `complete` and `defer`
  answer `Error::StoreAgain` when a value names a swept object, and `stored_again`
  removes an unchanged, not-`deleting` row once the worker confirmed the object.
  `restore_value` puts an expired value back.
- **`catalog.export`, `lineage.emit`, `history.export`** (`src/catalog.rs`,
  `src/lineage.rs`, `src/history.rs`) are external, produce only and are due only while
  a destination of their kind is applied; the claim carries the applied destination
  settings, and the worker's probe gates each step.
- **`lineage.import`** (`src/lineage_import.rs`) is external and due only while the
  applied project declares `lineage.imports`; the claim carries the applied imports and
  the worker's probe (an acknowledged record not projected yet, or new complete bytes in
  a location) gates each step. It writes only `lineage_import` and `lineage_occurrence`:
  an imported event never triggers a run or satisfies a condition.

## Project plan and apply

`flow_engine::project` compares a project's desired state (`Desired`: flows with their
lowered `PlanSpec`, the routing policy and settings resources, each a list of values with
origin and source) with what the deployment applied, and applies the result.

- **Plan** (`plan_project`, one read, no writes) produces the canonical
  `rflow.project-plan/1` document (`docs/reference/project-plan.md`): an action per flow
  and resource (`create`, `update`, `none`), every value, `before`/`after` for changed
  values, the base (incarnation, project generation, policy generation, state digest),
  the bodies of changed flows and policy, and `plan_digest`. Digests cover values, not
  provenance. The stored counterpart of the routing policy is always the current policy
  generation, so a direct `rflow policy publish` shows as a change.
- **Apply** (`apply_project`, one transaction under the exclusive deployment lock):
  `PROJECT_PLAN_DIGEST` for a document whose digests or bodies do not hold; a replay
  (nothing written) when a `project_revision` carries the plan digest;
  `PROJECT_PLAN_STALE` when the base is not current; otherwise the flow and resource rows
  (`changed_generation` checked), a new policy generation when it changed, and the next
  `project_revision`. Refusals are `Error::Invalid` with those codes;
  `RESOURCE_OWNED_ELSEWHERE` when another project owns a row.
- **Registered flows.** `submit_flow(name, request)` admits a run of the flow row's
  current revision, recording `run.flow`; an existing run of that flow replays or
  continues on its own revision, and a run of another flow or of a direct submission is
  `Conflict`. Runs never move to a newer revision. The flow name is the stable flow
  identity for later lineage and catalog jobs.
- **Settings.** Resources are stored and shown. `applied_maintenance()` returns the
  handle's settings with `worker_idle_ms` from the applied `retention_policy/workers`
  `idle` value, `strict` from `maintenance/default` `strict` and `batch` from its
  `max-items` (clamped to 1..=256); `rflow worker` reads
  them at start (`--reap-idle-ms` overrides the idle age). `applied_worker_profile(name)`
  renders a `worker_profile` resource as the capability document
  `eligibility::WorkerProfile::parse` reads, plus `slots` and `idle_exit_ms`, for
  `rflow worker --profile-name`.
- **Partition domains** (`project/partitions.rs`). `Desired.partitions` carries
  the `partitions:` domains and, later, the time domains derived from code; each is a
  `partition_domain` action (`create`, `update`, `none`, `adopt`, `reactivate`,
  `retire`) whose values are its definition document (`partition_domains.rs`). The base
  covers each domain's name, kind, state, digest and owner, not its revision: membership
  is operational state no plan reads. Apply takes the domain rows (lock 10) after every
  other row, by name, and writes a new revision only for a changed definition.
  `change_membership` (dynamic domains only) writes one revision per changing command:
  a new key at the next ordinal, a reintroduced key as a new row with its first ordinal,
  a retired key's live row retired at it; a repeated command writes nothing.

## Automation

Automation is evaluated by workers, not a daemon: every worker whose roles hold
`automation` (the default roles do), including the one `rflow run --target` starts, runs
`automation_pass` as one step of its loop, after recovery and propagation and before task
claims, at most once a second and again at the next due time (`AutomationPass.next_ms`).
A worker following one run (`execute`, `resume`) does not.

- **Probe first.** `automation_work()` reads the earliest due automation and the earliest
  pending request. With nothing due and nothing pending the pass writes nothing.
- **Evaluate** (`evaluate_automations(limit)`): due rows are discovered with a read, then
  each is evaluated in its own write transaction that locks the deployment row and then
  the automation row, and re-reads it. A second evaluator waits for the lock, sees the
  cursor and `due_at_ms` already moved and writes nothing. One `match` on the kind picks
  the evaluator: `schedule` (`automation::schedule`), `condition`
  (`automation::condition`), `backfill` (`automation::backfill`), `sensor`
  (`automation::sensor`) and `recovery` (`automation::recovery`). The probe and the discovery query read only `active` rows of
  those kinds (`load_due_automations(kinds, limit)`), so paused rows and rows of a kind
  with no evaluator never hide a due one.
- **One schedule step.** Outcomes of its open dispatched requests are recorded first
  (`admit::track`, from the run summary or the tombstone). Ticks in `(cursor, now]` are
  computed from the stored definition (`cron` five fields with the Vixie day-of-month OR
  day-of-week rule, or `every` aligned to multiples of the interval from the Unix epoch)
  in the definition's timezone over the pinned calendar intervals the project apply
  stored. A civil time in a gap fires once at the end of the gap (`civil_gap`), one in a
  fold once at its first occurrence (`civil_fold`); ticks past the calendar's horizon are
  `failed`, never guessed. `catchup.mode`:
  `latest` (default) requests the latest due tick and records the earlier ones as one
  `coalesced` range in the evaluation; `none` requests a tick only when it is the only one
  due and records the rest as `missed`; `all` pages the ticks oldest first through
  `admit::admit`. `start-deadline` skips a late tick under `latest` and `none` with a
  request row `skipped: missed_deadline`, and under `all` records the late ticks as one
  `missed_deadline` range. Each request's key is the tick instant `YYYYMMDDTHHMMSSZ`;
  its context is canonical JSON (`automation`, `kind`, `key`, `scheduled_at`,
  `interval`, `civil`) and its payload digest is
  `context_digest` of it; dispatch submits it as the run's `run.context`
  (`RunRequest::with_context`). A tick that already has a
  request row (an operator skip written ahead of time) keeps it and is listed as
  `recorded`.
- **Tick partitions** (`automation/partitions.rs`). A schedule's
  `partitions` value is a rule (`previous`, `current`, `all`, `{last: N}`,
  `{offset: -K}`) or a mapping of domain to rule. `partitions::resolve` checks it against
  the flow's plan at project plan (the binding domains of its materialized outputs and its
  inputs; `SCHEDULE_PARTITION_REQUIRED` for a needed rule that is missing or ambiguous,
  `SCHEDULE_PARTITION_INVALID` for the wrong kind, an unused domain, a rule on an
  unpartitioned flow, or `current` (`{offset: 0}`) over a selecting asset without
  `include_open`); at evaluation `Mapper::read` resolves it again against the stored
  flow's current plan and each time domain's current definition revision, and
  `Mapper::select(tick)` maps the tick through `TimeDomain::containing` and `shift`
  (`all` for a static or dynamic domain). The selection is the request context's
  `partitions` (the field `partition::selections` reads at submission), so the run pins
  it like `--partition`; a tick past the domain's horizon fails the evaluation. Under
  `all`, the lazy member iterator computes the next due tick's selection ahead (across
  pages): a tick whose successor selects the same partitions is recorded `skipped:
  same_partition` without using backlog room, so each group of consecutive equal
  selections runs once, at its latest due tick. The evaluation explanation lists the
  selections of its requests (`partitions`, first 32). A schedule without `partitions`
  reads no plan.
- **Cursor and due time.** The cursor (decimal Unix ms, "evaluated through") moves to now,
  except when `all` stopped short of the due ticks, where it holds at the last admitted
  tick. `due_at_ms` is the next tick, now for a full batch with more to page, or ten
  seconds on for a full backlog. An evaluation row is written when something was
  decided: requests, a recorded range, or a change of result (`failed`,
  `target_missing`, `target_retired`). A full backlog writes none and records
  `backlog_full` as the row's last result. A retired or missing target flow moves the
  cursor with the clock and retries each minute, so its ticks are passed over rather than
  caught up on reactivation.
- **One condition step** (a trigger, `triggers:` in the project). `when` is parsed from
  the stored values and evaluated three-valued (Kleene `all`, `any`, `not`; unknown never
  requests) over one cut read in the step's transaction. With a run predicate the
  candidates are the watched flow's finished runs with a matching outcome created at or
  after the cursor's `from_ms`, read through the anti-join of `Tx::load_finished_runs`
  (outcome-filtered; it hides any run whose `run_key` already has a request), at most
  `max-backlog` open; the other conjuncts gate the oldest, which waits. The key is
  `flow_store_api::automation::run_key(run)` (the id up to 64 bytes, else its SHA-256 hex;
  SQLite registers `rflow_sha256_hex` for the same expression in SQL). Without one, a true
  expression's key is the digest of the cut's evidence and an outstanding request
  suppresses a new one (`backlog_full`, `suppressed: in_flight`). Asset predicates read
  `Tx::load_latest_materialization` (and, for `checked`, `Tx::load_asset_records` of
  that commit) and are judged by `evidence::evaluate`: `materialized`, `checked` (every
  `error`-severity verdict of the newest materialization's own commit is `pass`),
  `missing`; `updated` compares with the `(accepted_at_ms,
  commit)` the cursor (canonical JSON `{from_ms, seen, explained}`) keeps per asset, and
  an update by the trigger's own run is absorbed. A newest record that is accepted
  evidence of an empty asset (`Coverage::Empty`, `AssetEvidence::Empty`) makes every
  asset predicate false with reason `empty`, `missing` included (decision 9.3), and a
  fill's `materialized` count (`automation::admit::coverage`) counts value records only.
  Read whole, a partitioned asset is unknown (`partitioned`). The evaluation row (tree
  with values and reasons, cut) is written only when requests are created or the digest
  of result and explanation changes; due again after `every` (default 30 s), within 1 s
  while the watched flow has unfinished runs. `Engine::pause_trigger` and
  `resume_trigger` (`--catch-up latest|all|none`) change the row.
- **Slice conditions** (`automation/slice_condition.rs`). Without a run
  predicate, a trigger whose subjects are bound to a partition domain (a `partitions:`
  scope on a leaf, `{deps: KEY, all|any: STATE}`, or a subject bound in a registered
  plan) is evaluated per candidate slice. `evaluate_one` first reads a `Prefetch` in an
  `Intent::Read` transaction: the candidates (the scope over the first bound subject's
  slices, `latest` by default on a time domain, at most `max-candidates`) and every
  subject's `SliceEvidence` from `partition::status::read`, the partition status computation (status,
  standing, `changed`, in-progress), plus check results for `checked` and, for `deps`,
  each candidate's upstream slices (`task_slices` of the subject's producer task in the
  target plan at the current domain revisions). The write transaction locks the row,
  evaluates only if it equals the row the read saw, and judges each candidate with
  `evidence::evaluate` over `Subjects` whose assets are that slice (`AssetEvidence::Slice`)
  and whose `deps` are its inputs. A true slice requests one run selecting it
  (`context.partitions`) keyed by SHA-256 of the slice key and its evidence, unless a
  request of the trigger for that slice is open (`suppressed: in_flight`) or the key was
  already requested (`recorded`); at most `max-backlog` outstanding. The read before the
  write keeps the lock order: the status reads take invocation, run and scope rows that
  sort before the automation row. A condition that cannot be evaluated over slices is
  `failed` with its reason (no bound subject, several domains, an unregistered domain, a
  static or dynamic domain without a scope); `condition::check_slices` refuses those it
  can at plan.
- **Bounded admission** (`admit::admit`, shared with backfills and backfill policies):
  members in lazily with a key, flow, context and optional ordinal; requests out, at most
  `batch` per step and never more than `max-backlog` minus the requests still open
  (`Standing.outstanding`: pending, or dispatched without an outcome). `order:
  sequential` admits only when nothing is outstanding; after a failed or cancelled
  predecessor `on-failure: wait` stops, `fail` records `skipped: predecessor_failed` and
  `skip` admits. A member is consumed only when admitted or recorded.
- **Dispatch** (`dispatch_requests(limit)`): pending requests in
  `(not_before_ms, created_at_ms, automation, key)` order, stopping at the first not yet
  due. Each is submitted (`submit_request`: a backfill member with `submit_flow_revision` of
  the pinned revision, any other with `submit_flow`) as run `AUTOMATION:KEY`
  (`automation::request_run`), so a dispatcher that died after creating the run, or two
  dispatchers at once, replay the same run; then the request is marked `dispatched` with
  the run and revision in a second transaction that re-checks it is still pending.
  Refusals: `RUN_LIMIT_REACHED` records `skipped: run_limit` for a schedule with
  `catchup` `latest` or `none` and keeps the request pending ten seconds on otherwise;
  `FLOW_RETIRED` and `FLOW_NOT_REGISTERED` record `flow_retired`, `RUN_EXPIRED` records
  `run_expired`, a run of that id with other content records `run_conflict`. A refusal of
  the selection itself (`RequestReason::SELECTION_REFUSALS`: `PARTITION_SELECTION_INVALID`,
  `_REQUIRED`, `_TOO_LARGE`, `_UNBOUNDED`, `PARTITION_RANGE_UNORDERED`, `PARTITION_KEY_INVALID`)
  records the code in lower case and is final; every other refusal keeps the request
  pending ten seconds, since a later state (a run limit, a domain or binding to apply, a key
  past the pinned calendar) can clear it. The evaluation row is immutable, so
  `show_schedule` and `sensor_evaluation` add `refused` (`{key, code}`) to an evaluation's
  explanation as read, from the requests it `requested`. An undecided
  commit leaves the request pending for the next pass.

Every step is a short transaction and every write is keyed, so a crash or a lost commit at
any point leaves state the next pass completes: a lost evaluation is recomputed from the
same cursor, a committed evaluation's requests stay pending until dispatched, and a run
created before its request was marked is found by its id.

Operator actions on a schedule are one write transaction each at the database clock, checking the row's
revision and evaluation like an evaluator, so they never race one:

- **Pause and resume** (`pause_automation`, `resume_automation`, `automation::operator`)
  set the state; pause clears the due time and keeps the cursor, resume makes it due now,
  so the next evaluation catches up from the cursor under `catchup`. Dispatch ignores the
  state: requests already made still run. An ended row is `AUTOMATION_ENDED`; the same
  state again writes nothing.
- **Skip** (`skip_tick`, `automation::schedule`) writes the request row of a tick ahead of
  the evaluator: `skipped`, reason `operator`, evaluation 0, the operator's reason in the
  context under `skip`. The evaluator loads each admitted key and keeps a row it finds
  (`recorded` in its explanation) instead of inserting one, so the tick never runs. A tick
  with a row of any other kind, or at or behind the cursor, is refused (`SCHEDULE_TICK_*`).
- **Next ticks** (`schedule::upcoming`, `project::preview`) are computed from the stored
  definition (`show_automation`, after the later of the cursor and now) or from a desired
  schedule pinned as a plan pins it (`rflow project show`, offline). A plan whose
  managed `paused` disagrees with an operator's state is `drifted`, not `update`.

### Backfills

A backfill (`automation::backfill`) is an `automation` row of kind `backfill` created by
`create_backfill`, never by a project apply (`managed_by` is `direct`). It is a clean
engine call that an automatic policy makes with `StartedBy::Policy`; the origin
is the document's `started-by` value.

- **Creation.** The spec is checked before the store is touched. The flow must be active;
  its revision is pinned in `pinned_revision` and every member is submitted with
  `submit_flow_revision`, which refuses a run of that id with another flow or revision
  as a conflict. A range (`Membership::Schedule` with the schedule's document pinned, or
  `Every`) is stored as values only and sealed at once (cursor set, due now). A key list
  is written as `automation_member` rows in pages of `MEMBER_PAGE`, one transaction each,
  starting at the first page whose first ordinal is missing, with the row unsealed
  (cursor `None`, never due) until a last transaction sets the cursor and bumps the
  revision. The same name and spec digest continue or replay; another digest is
  `BACKFILL_CONFLICT`. A sealed campaign is never regenerated.
- **One backfill step.** `admit::track` records finished outcomes (`max-active` as the
  limit, `cursor.last` as the previous key for `sequential`). A retired or missing flow
  records `target_retired`/`target_missing` once and retries each minute without moving
  the cursor. Otherwise a lazy `Source` pages ticks after `cursor.after` (or members after
  that ordinal), classifies each key against its sources (the schedule's requests and the
  `prior` backfills' requests) under `reprocess`, yields members to `admit::admit`, and
  passes over at most `SCAN` keys a step. The cursor (`after`, `consumed`, `last`,
  `cancel`) moves past every member admitted, recorded or passed over before the first
  one not taken. A campaign whose membership is exhausted with nothing outstanding is
  `completed`; otherwise it is due now (a full batch, or more to scan) or, as a fallback
  (`RETRY_MS`), ten seconds on. An evaluation row is written when the cursor moved, the
  campaign completed or the result changed.
- **Wake on a member's end** (`automation::wake`). Every transaction that writes an
  invocation terminal (claim settle, completion, expiry, resolution, cancellation, run
  cancellation, propagation, reconcile) calls `wake::follow` with its mutations: for each
  run it moved to a terminal state that a backfill started (`StartedBy` kind `backfill`),
  it locks the backfill row, re-reads the run's states under that lock and, when the run
  ended, sets the campaign's `due_at_ms` to now in the same commit (an active, sealed
  campaign not already due). Re-reading after the lock makes two concurrent ends of the
  run's last two invocations wake it at least once; `evaluate_one` re-checks the due time
  under the row lock, so one evaluation follows each due point. A claim settle that woke
  commits and continues in a new transaction, so the claim loop never holds the
  automation row while locking other invocations. The dispatch mark wakes the campaign
  when the member's run ended before the request was marked. The engine records the wake
  (`take_woken`), and the worker then runs its automation pass at once.
- **Outcome and waiting** (`Outcome`, `backfill_due`). `show_backfill` reports where the
  campaign stands (running, waiting behind a failed member, unsealed, paused, succeeded,
  failed, cancelled; read-only `admit::track`). `backfill_due` gives the earliest stored
  time something of a running campaign may move (its own due time with nothing
  outstanding, a pending request, a member run's `run_due`, a running attempt's lease
  end), which `ExecOptions::await_backfill` sleeps to (`rflow backfills wait`).
- **Operator commands.** `pause`/`resume` change state and due time (refused
  `BACKFILL_UNSEALED` before sealing, `BACKFILL_ENDED` after the end; a repeat is a
  replay). `cancel` records pending requests `skipped: cancelled`, stores the reason in
  the cursor and, with `runs`, calls `cancel_run` on each open run after the commit.
  `repair` submits a linked rerun (`Engine::rerun`, seeds = tasks not succeeded,
  downstream and upstream; a task skipped `not_selected` is not a seed) of the member's
  failed or cancelled run as `NAME:KEY.rN` with the same context, then repoints the request at it in a transaction that re-checks the
  request still names the failed run; a repeat while the repair is open replays.
- **Ordered keys.** A `--keys` spec of a flow whose plan orders tasks is sorted by
  position (byte order of the key) before its digest, so a reordered list replays; each
  key must be a position of every ordered task (`interval`/`recorded`: a canonical
  `YYYYMMDDTHHMMSSZ`, and the derived value `membership.positions: interval` gives each
  member `scheduled_at`; `explicit`: any key) and an `interval`/`previous` order refuses
  any list (`BACKFILL_KEY_UNORDERED`: only a calendar gives a previous position). `pin`
  re-checks the order against the pinned revision.
- **Waiting runs** (`AutomationView::waiting`, schedules and backfills): for the first
  `limit` outstanding requests, `Engine::run_waits` reads the first page of the run's
  tasks and, for each `ready` one, its claim context: guard 7's `RunLimit` once for the
  run, else guard 9's `Wait::Gate` for each gated task. Read-only; nothing is parked.
  `ORDER_WAIT_WITH_RUN_LIMIT` is attached (as on `Explanation::hazard`) when the run waits
  for its flow's limit and `FlowUsage::gate_waiting` exceeds the run's own ready gated
  invocations.
- **Lock order.** The backfill's automation row (`load_automation` under a write
  intent; the evaluator holds the deployment lock first, as for every kind), then its
  request rows, then reads of the request rows of its sources. A source is a schedule or
  an earlier backfill, never a later one, so no cycle exists. Creation inserts the new
  row; each member page and the seal lock only that row. `cancel_run` and the repair's
  rerun run in their own transactions after the backfill's commit. A run-ending
  transaction takes the backfill row after its run, invocation, attempt, propagation,
  scope and order-unit locks and before `partition_domain` and `named_limit` (as a sensor's completion does);
  no automation transaction locks a run or invocation, so the order cannot invert.
- **Coverage** (`admit::coverage`): every request paged once; a dispatched request without
  a recorded outcome counts its live run outcome; succeeded members whose run recorded a
  materialization or a check are counted from the run page and its asset records.
- **Excluded tasks.** A spec's `exclude` (sorted task names, at most
  `MAX_EXCLUDED_BYTES` in all) is a value of the spec, so of its digest, and each member's
  context carries `exclude`; an empty one adds nothing, so operator digests
  are unchanged.
- **Partition campaigns** (`Membership::Partitions`, `automation::slices`). The
  spec names a domain (inferred when the flow's non-reported outputs use exactly one;
  a multi domain is refused), a selection (`keys`, `range` or `all`), `chunk` (default
  1, at most `MAX_CHUNK`) and optional `assets` (outputs of that domain, the members'
  `select`). `reprocess` is `missing`, `failed`, `stale` or `all`; `stale` is refused for
  any other campaign. `pin` adds the derived values
  `membership.domain`, `membership.revisions` (every registered domain of the plan at its
  current revision), `membership.cut` and `membership.assets`, and `prior` as for any
  campaign; a selection over
  `MAX_PARTITION_KEYS` keys is refused. No member row is written: each step pages the
  selection lazily at the pinned revisions (`Scan`), so members retired, discovered or
  reintroduced after creation change nothing. A slice is judged against the partition status
  (`partition::status::read`) of the selected outputs: `in_progress` is passed over;
  `missing` runs a slice with no record of a selected output, `stale` one a selected
  output of which is stale, `all` every one; any other slice (`empty`, `current`,
  `unknown`, and `missing` under `stale`) is kept. `failed` first reads the `prior`
  campaigns that are partition campaigns over the same domain, latest first
  (`slices::earlier`; a `chunk: 1` prior by the member key of each slice, a chunked one
  by paging its requests and expanding each member's selection at its pins): the newest
  member covering the slice decides, failed or cancelled runs it, succeeded keeps it as
  `succeeded`, still open passes it over as `in_progress`. A failed or cancelled one is
  also kept as `succeeded` when every selected output's current record of the slice (the
  same status read) was accepted after that member's run ended (`slices::since`; the end
  is the latest attempt end, cancellation or creation of the run, else its tombstone
  time), so a slice another run wrote since, inside or outside a campaign, is not run
  again; a slice no prior member ran
  (or only skipped) is judged as under `missing`. Kept slices are counted
  by status in `cursor.kept`. Runnable slices are grouped up to `chunk` per member:
  consecutive windows of a time domain as `{"range": [F, L]}`, otherwise `{"keys": [..]}`,
  within `CONTEXT_BYTES`. A member is `NAME:KEY`, `KEY` its first key (or `p-` and 16 hex
  digits when the key is longer than `MAX_MEMBER_KEY` or not a run-id segment); its
  context carries `partitions`, `partition_revisions` and `select`. `cursor.slice` and
  `cursor.consumed` are the last slice position taken. `show_backfill` adds
  `slices` (`SliceCoverage`: requested slices, slices per member outcome, `materialized`
  and `empty` from the member runs' records, `not_run` by status).

### Automatic backfill

`automation::fill` is an opt-in policy per schedule, derived by the project
loader from `flows.settings.FLOW.backfill` as an automation of kind `condition` named
`SCHEDULE.fill` whose definition has `policy: backfill` (`fill::is_policy`; the
evaluator's one `match` sends it to `fill::evaluate`, a trigger to `condition`).

- **Plan.** `fill::check` reads the values (`lookback` required: a date, an instant or a
  duration; `max-active`, `max-members`, `order`, `on-failure`, `exclude`), requires a
  desired schedule of the same flow, a name of `SCHEDULE.fill`, a schedule name of at
  most `MAX_SCHEDULE_NAME` bytes, and an exclusion that `link::excluded` accepts on the
  desired plan. Refusals are `BACKFILL_POLICY_INVALID`. Removing it retires it, as for
  every condition.
- **Cursor.** Canonical `{through, open, started}`: the latest tick considered (seconds),
  the backfill it last started, and a count. A bare number, which apply writes, is a
  fresh cursor. It only moves forward, so a tick is offered once.
- **Evaluation**, one transaction under the policy's row lock (after the deployment lock):
  while `open` names a backfill that has not ended, `backlog_full` and ten seconds on. A
  missing or retired schedule or flow is `target_missing`/`target_retired`; a paused
  schedule waits without a record. Ticks of the schedule's pinned calendar after
  `max(through, lookback start - 1, schedule start - 1)` and at or before the schedule's
  own cursor are classified from its request rows, at most `max-members`: no request,
  or `skipped` as `run_limit`, `operator` or `missed_deadline`, is a gap; a dispatched
  request whose run finished is not; a pending or unfinished one stops the scan before
  it; once there is a gap, any other skip ends the scan after it, so the range holds
  nothing else to run. With a gap, `backfill::create_in` inserts in the same transaction
  a range campaign `SCHEDULE.fill-KEY` (first gap) over `[first gap, last gap + 1 s)`,
  `reprocess: missing` (so failed ticks are passed over, never re-run), the bounds,
  `StartedBy::Policy`, and the exclusion; a name taken by another spec is replaced by a
  digest name. The result is `requested`; otherwise `advanced`. Due now when more ticks
  remain to scan, ten seconds on while a backfill is open or a tick is outstanding, else
  at the schedule's next tick.
- **Once.** The backfill row and the cursor commit together: a lost commit stores
  neither, a lost acknowledgement both, and a second evaluator waits on the row lock and
  then sees the cursor. The campaign is then an ordinary backfill campaign (holds,
  once-only admission, `max-active`) with the flow's revision at that evaluation pinned.
- **Necessity.** For a flow whose non-reported outputs use one partition domain
  (not multi; several are `Failed`), the gaps are slices, not ticks: from the cursor's
  `slice`/`at` (time windows ending by the evaluation, static keys by position, dynamic
  members by ordinal at the current revision), at most `max-members` slices, a slice is a
  gap when the partition status of every selected output is `missing` and no failed schedule
  request selected it (a tick that ran is never a gap). An `in_progress` slice, or one an
  open schedule request selected, stops the scan before it. The gaps start one partition
  campaign over their keys (`reprocess: missing`), as a tick campaign does; the cursor
  stores `domain`, `slice` and `at`. A flow without a domain keeps the tick path.

## Sensors

A sensor is an automation row of kind `sensor` whose `flow` is its evaluator flow
of the same name: a plan marked `evaluator: sensor` (`PlanSpec.evaluator`,
`plan::Evaluator`, kept general for recovery evaluators), one task, no edges,
outputs or assets (`INVALID_EVALUATOR_PLAN`), loss policy `retry_safe`. `submit`,
`submit_as` and `submit_flow` refuse it (`FLOW_IS_EVALUATOR`) except as the automation's
own current evaluation run.

- **Evaluate** (`sensor::evaluate`, under the automation row lock): record the latest
  evaluation's run outcome; while it is outstanding only move `due_at_ms` to now +
  `every`; a finished run without an accepted evaluation is a `failed` evaluation row; a
  missing or retired evaluator flow is `target_missing` / `target_retired`, recorded once.
  Otherwise evaluation N+1 is the request `eval-N+1` of the evaluator flow, run
  `NAME:eval-N+1`, context `{automation, kind, key, cursor, cursor_revision}`, and
  `evaluation_run` names it. The dispatcher submits it like any request.
- **Accept** (`sensor::accept`, called by `Engine::complete` in the transaction that
  accepts the evaluator task's result, after the fence check, so a stale attempt never
  gets here): the body's `Envelope.evaluation` (`Evaluation{requests, cursor, more}`, at
  most 256 requests and 3072 cursor bytes, checked in the envelope) is compared with the
  locked row. A cursor revision other than the one the context carried is
  `cursor_superseded` (nothing applied, due now). Bound problems are `failed`. A key
  already requested with another payload, or one key twice with different payloads, is
  `request_conflict` and applies nothing; the same payload is a replay. Otherwise new
  request rows (`NAME:KEY`, context `{automation, kind, key, params}`) are inserted in key
  order, the cursor moves (revision + 1 when it changed), `more` makes the row due now,
  and the evaluation row records `requested` or `advanced` with the replayed and
  conflicting keys (first 32) in its explanation. The task's own outcome is accepted as
  succeeded either way; the decision is on the evaluation row. An envelope with no
  evaluation keeps the cursor.
- **Membership.** `Evaluation.discoveries` and `retirements` (domain to
  keys, at most 16 domains and `MAX_MEMBERSHIP_KEYS` keys per domain each way, part of
  the envelope digest only when present) are applied by
  `partition_domains::membership_mutations` with source `sensor:NAME`, after the
  requests are checked and before they are admitted, domain by domain in name order
  (lock 10, after the automation and request rows): one new revision per changing domain,
  nothing for repeats. A refusal (`PARTITION_MEMBERSHIP_FIXED`, `PARTITION_KEY_INVALID`,
  `PARTITION_KEY_UNKNOWN`, `PARTITION_DOMAIN_RETIRED`, an unregistered domain) makes the
  evaluation `failed` and applies nothing of it. A request's `partitions` (canonical
  `Selections` JSON) goes to its context's `partitions`, so the run selects and pins it at
  dispatch, after the membership commit: a request never sees a key its own evaluation
  has not yet made a member, and a later retirement leaves a run's pinned revision as it
  was (P12). The explanation's `membership` lists per domain the revision and the keys
  added, reintroduced, retired and unchanged (first 32 each).
- **Operator** (`sensor_evaluation`, `pause_sensor`, `resume_sensor`,
  `reset_sensor_cursor`): reset bumps the revision, so an evaluation in flight is
  superseded at acceptance; requests already made stay, so an old key replays.
- **Manual evaluation** (`evaluate_sensor(name, actor)`, `rflow sensors evaluate NAME
  --target T`): under the same row lock, `sensor::evaluate` with `manual: {actor, at_ms}`
  starts evaluation N+1 as if the sensor were due. Its context and every evaluation row
  of it (accepted, refused, superseded or failed) carry `manual`; an accepted one that
  changes nothing is still recorded, `no_action`. `due_at_ms` stays as it was. What a
  scheduled pass would wait on or record instead refuses it (`SENSOR_REFUSED`, nothing
  written): an outstanding evaluation, a paused or retired sensor, a missing or retired
  evaluator flow. The evaluator run is dispatched, run and accepted as a scheduled one is,
  so a manual and a scheduled start race on the row lock and the `expect_revision` /
  `expect_evaluation` fence: one starts, the other finds it outstanding.

Lock order: invocation and attempt, then the automation row, then request rows in key
order, the same as an evaluation pass's.

## Recovery evaluators

A recovery evaluator is an automation row of kind `recovery` whose `flow` is its
evaluator flow of the same name, a plan marked `evaluator: recovery` with the same shape
rules as a sensor's (one `retry_safe` task, no outputs; `FLOW_IS_EVALUATOR` by hand). Its
values: `select.flow` (required; a declared flow that is not an evaluator), `select.task`
and `select.reason` (a word or a list) from the `@recovery` decorator; `allow` (required,
at least one of `established_non_start`, `release_exclusion`, `authorise_repeat`,
`abandon`); `max-actions` (default 1, at most 100); `after` (minimum hold age, default 0);
`every` (scan interval, default 30s, at least 1s); `paused`. `recovery::check` refuses bad
settings at plan time (`RECOVERY_INVALID`). There is no daemon: the scan is the kind's arm
of the automation pass, so only workers holding `automation` scan, and only workers holding
`tasks` run bodies.

- **Scan** (`Engine::evaluate_recovery`): open holds are paged after the row's cursor
  `{"after": [run, task, epoch]}` in a separate read transaction (no automation load locks
  an invocation or attempt). A hold matches the selector, is older than `after`, is not a
  hold of an evaluator flow's run, and has no request yet. The write transaction then locks
  the deployment and the automation row, requires the row unchanged since the scan, records
  the outcomes of earlier evaluator runs (`admit::track`; a run that ended without an
  accepted decision is one `failed` evaluation row and its hold is never asked about
  again), and admits one request per new hold, keyed `hold-` + 32 hex of the digest of
  `(run, task, epoch)` (`recovery::hold_key`), run `NAME:KEY`. The request context
  (`recovery::context`, at most `CONTEXT_BYTES`, dropping `run_context`, then
  `resolutions`, then `scopes` to fit) carries the hold, the task's loss policy, `once`,
  scopes, retries and cancellation, the latest attempt, its worker, the resolutions
  already recorded and their count, the automatic actions already taken on the task,
  for an ordered task its `order: {stream, position, waiting}` (`order::hold_order`:
  `waiting` counts the unfinished occupants of the stream's next recorded position, which
  wait on the hold) and the held run's own context. A full page is due again at once; otherwise at the next
  `every` or the earliest hold not yet old enough.
- **Dispatch**: `submit_flow` admits the evaluator run only for a request whose hold is
  still open (`recovery::requested`); a hold closed before dispatch is `skipped:
  hold_closed` and is never evaluated.
- **Accept** (`recovery::accept`, called by `Engine::complete` in the transaction that
  accepts the evaluator task, after the fence check): the body's
  `Envelope.evaluation.recovery` (`RecoveryDecision{action, reason, evidence, risk}`;
  texts at most `RECOVERY_TEXT_BYTES`, evidence a digest) is decided under the automation
  row and request locks, then the held invocation, hold and scopes as `resolve` loads them.
  No decision (or no evaluation) is `no_action`. The evaluator's own rules, narrower than
  an operator's, are `resolution_refused` with the rule in the explanation: a sensor-shaped
  reply (`invalid`), a paused or retired evaluator, invalid settings, an action outside
  `allow` (`not_allowed`), a blank or multi-line reason (`invalid`), a missing hold
  (`stale`), any resolution recorded on the hold after the context was read
  (`superseded`), `max-actions` automatic actions already on this task over all its epochs
  by any evaluator (`max_actions`) and `reconcile_completion` without a receipt or on a
  task with no consumer port (`not_offered`). Otherwise
  the action is a `ResolveRequest` with actor `evaluator:NAME`, the reason as explanation
  and the evidence digest, decided by the unchanged `protect::decide_resolve`: a record is
  written with its mutations and the evaluation is `resolved`; a rejection is
  `resolution_refused` with the operator's word (`stale`, `conflict`, `invalid`). Every
  outcome writes one evaluation row (with the run) and moves the row's evaluation number.
- **Operator**: `resolve` refuses an actor starting `evaluator:`
  (`RESOLUTION_ACTOR_RESERVED`). An operator is never blocked by a pending evaluator: both
  record under the hold's lock and the second writer is refused.
- **`reconcile_completion` only for consumer tasks.** The engine route retains no success
  envelope in any store or on any host: a worker keeps an undecided envelope only in its
  own memory, and `rflow recovery resolve --action reconcile-completion --result PATH`
  reads a document the operator supplies. A consumer task's result is a consumption
  result, which the hold context describes (`consumption`: per consumer its generation,
  sequence, operation identity, count and versions): the evaluator returns the target's
  receipt (and changed rows) and acceptance builds the envelope with
  `consumers::reconciliation`, as `--consumed` does. Any other task is `not_offered`.

Lock order: evaluator invocation and attempt, the automation row, the request row, then
the held invocation, its hold and its scopes. No transaction takes the held group first
and an evaluator group second.

## Rules worth knowing before changing anything

- **Completion needs a live lease.** An expired lease is stale even before recovery ran,
  and a lease is capped at the deadline, so no result is accepted after the deadline.
  The one exception is the current fence's own `deadline` failure for a lease that
  ended exactly at the invocation's deadline: the worker stopped the body at the cutoff
  the lease ended at, so that report is accepted until recovery settles the attempt.
  Recovery that comes first still holds it.
- **Replay is by commit id and whole content.** The identical envelope returns the stored
  receipt and writes nothing; the same commit id with any difference is `Conflict`.
- **Retries count accepted failures** (`retries_used`), not dispatches. A lost attempt
  under `RetrySafe` does not spend retry budget. Jitter is derived from the failed
  attempt's id, so the chosen time is reproducible and stored once in `not_before_ms`. A
  retry that could only start at or after the deadline is not scheduled, and a failure
  the worker reports with class `deadline` (it stopped the body at the deadline, where
  the lease ends) is final whatever the policy says.
- **Cancellation never relabels a dispatch.** Never dispatched: `cancelled`. Dispatched
  and unresolved, including a scheduled retry and a recovered `RetrySafe` task: `held`
  with the cancel flag. An outcome that already won stands.
- **Trigger rules read terminal states only.** `failed`, `upstream_failed` and `cancelled`
  count as failed; `skipped` is separate. `all_success` and `none_failed*` settle as soon
  as one failure is known; `one_success` becomes ready on the first success. Every rule,
  hooks included, decides from the waiting task's predecessor counts (see "Incremental
  readiness").
- **Successor readiness is bounded.** A completion evaluates its `waiting` direct
  successors itself when there are at most `Limits::fanout`; otherwise, and for every
  terminal state reached outside a completion, it writes one `propagation` row. A
  settlement produced while evaluating dependants also writes one, so cascades are
  drained by `propagate`, never inside the completion.
- **A returned attempt is not a failure of the task.** `return_unavailable` leaves
  `retries_used` alone and schedules nothing; guard 8 is what keeps the invocation from
  being dispatched again. Cancelling it afterwards follows the dispatched rule above.
- **Attempt ids are derived** from the deployment incarnation, invocation and epoch. The
  engine uses no randomness; `Tx::fresh_id` supplies worker, run and incarnation ids.

## Tests

- `tests/memory_conformance.rs`: the conformance cases on the memory store. The linked-run
  and restore cases (`conformance/linked.rs`) need `Backend::restore_copy` and
  `Backend::lose_outputs`; the checkpoint cases (`conformance/checkpoints.rs`) also need
  `Backend::lose_checkpoints`.
  The run-context cases (`conformance/context.rs`) cover storage, replay, conflict, the
  bound and admission on every store.
  The project cases (`conformance/project.rs`) cover plan determinism, apply and replay,
  stale and edited plans, ownership and registered-flow revisions on every store.
  The join cases (`conformance/joins.rs`) run a join at `max_edges_per_task` end to end
  and assert, by `Controls::dependent_edge_reads`, one dependant edge read per
  predecessor completion; every trigger rule at width inline and by propagation; a
  restored half-settled join; reconcile after lost propagation; and a linked rerun whose
  bound predecessors are counted at submission.
- `tests/interleavings.rs`: every command sequence up to depth five by two workers and a
  controller on a two-task run, with the protocol invariants checked after each step;
  and every sequence up to depth four of two schedule evaluators, a lost evaluation
  commit and a lost acknowledgement, a dispatcher, a dispatcher that dies after creating
  its run, a finishing run and the clock moving by a tick, checking after each step that
  no tick has two requests or a run without its request, and that undisturbed passes
  then reach one dispatched run per due tick.
- `tests/interleavings.rs` `sensors`: every sequence of two sensor evaluators, an
  evaluation with a lost commit, a dispatcher, a worker answering evaluator runs (and one
  whose completion commit or acknowledgement is lost), an operator reset and the clock,
  checking after each step that no evaluator request is beyond the evaluation number,
  the evaluation run is the latest one's, every run has its request and every request's
  run exists, then that undisturbed passes dispatch every request and finish the latest
  evaluation.
- `conformance/sensors.rs`: sensors on every store: requests
  and cursor accepted with the outcome, two evaluators and a stale attempt, replay,
  conflict and reset, lost completion commits and acknowledgements, failed and refused
  evaluations, the by-hand refusals and pause, and the kind-aware probe.
- `conformance/recovery_evaluators.rs`: recovery evaluators on every store: one request per hold and the context it carries, resolve as
  `evaluator:NAME`, decline, outside `allow`, every `decide_resolve` refusal with the
  operator's word, the first writer in both orders, `hold_closed`, a failed evaluator, a
  lost completion commit and acknowledgement, `max-actions` on a later hold of the task,
  W15 (only `resolve` leaves `held`), pause, evaluator holds never evaluated and the plan
  refusals.
- `conformance/schedules.rs`: schedule ticks and dispatch on every store: one run per tick across two evaluators and dispatchers, lost commits and
  acknowledgements at each commit of evaluation, run creation and marking, `catchup`,
  `start-deadline`, `max-backlog`, the civil gap and fold, the refusal table and the
  probe that writes nothing.
- `conformance/partitions_orders.rs`: partitions' and ordering's raw rows on every
  store: round trips, keys and checks, compare-and-set updates, slice records, the gate
  read, the run retention guards and removal of the run tables, and restore's checks.
- `conformance/grouped.rs`: grouped ordered units on every store (W26, P34): a strict
  task covering several positions refused, a group's members, bound and once refusal; a
  group admitted on its first position's predecessor alone while successors inside and
  after its span wait until its one success gives every member its facts; a failed group
  satisfying nobody, its linked rerun occupying every member again, and a held group
  blocking its successors until reconciled. `tests/interleavings.rs` `grouped` explores
  the same world (a group and two outside successors) under claims, completions, expiry,
  propagation and the park recheck up to depth five.
- `conformance/limits.rs`: named limits on every store: N+1 members of an
  N-slot limit; one limit across runs, flows and a sensor's evaluator task with wakes in
  park order; no slot taken by a gate wait or a retained once admission; a deferral keeping
  its slot and a retry wait or final failure releasing it; a lost attempt releasing under
  `retry_safe` and holding until resolved otherwise; `slots` lowered below the held count;
  six hundred waiters leaving the claim scan to unrelated work; a limit attached without a
  new plan revision and a membership edit; group members and retirement; one slot or none
  after an unknown commit of the admitting transaction. `flow-store-postgres`
  `the_last_slot_of_a_limit_has_one_winner_and_a_release_never_loses_a_waiter` races two
  claims of the last slot, a parking claim against the freeing completion, and a
  definition change against a claim, on lock 11.
- `conformance/project_partitions.rs`: partition domains as project resources and their
  membership on every store: create with a pinned calendar and replay, a static
  key change as a new revision with the earlier one kept, membership that never stales a
  plan, warn, retire and reactivate, kind, owner, definition and timezone refusals,
  adoption of a direct domain, S10 retire and reintroduce at pinned revisions, the
  membership refusals and idempotence, and a calendar pin kept or renewed.
- `conformance/partitions.rs`: partitioned submission: pins kept through a
  continuation after a lost commit while membership grows (S12 at the engine), a fresh
  run at the new revision, replay with another selection conflicting, explanation and dry
  run; direct registration once; refusals before anything is written; slice write scopes.
- `conformance/automation_partitions.rs`: automation hooks of partitions
  on every store: `previous`, `{last: N}`, `{offset: -K}` by domain and `current` (over
  an asset with open windows) mapped per tick and pinned by the dispatched run; `catchup:
  all` hourly ticks over a daily domain grouped with `same_partition` skips; the plan
  refusals, `current` without `include_open` among them; sensor requests whose selection
  submission refuses (`PARTITION_SELECTION_INVALID`, `_REQUIRED`) skipped with the code
  once and listed under `refused` as shown; a sensor discovering,
  retiring and requesting keys with a run's pinned revision kept, every membership
  refusal applying nothing, and a lost commit or acknowledgement of the accepting
  completion applying the membership once.
- `conformance/partition_completion.rs`: completion with partitions on every
  store: value and empty slices with per-slice checks and requested versus actual
  coverage, every contradiction refused with nothing written, an optional keyed slot left
  unfilled, an empty poll (W23) and a reported port adding new and retired dynamic keys;
  `flow-store-postgres` `completions_adding_one_dynamic_key_together_add_it_once` races
  two completions on lock 10.
- `conformance/partition_status.rs`: partition status, slice reruns and selection
  on every store: missing, in progress (requested and reserved), current, empty
  and stale after an upstream rerun with the changed input named; a rerun narrowed to one
  slice re-executing it and binding the rest, the other slice keeping the parent's
  record, and `RERUN_PARTITION_OUTSIDE_PARENT`; a fresh run selecting a task or asset and
  its refusals. `conformance/conditions.rs` covers an accepted empty record against every
  asset predicate.
- `conformance/condition_slices.rs`: slice conditions on every store: a `deps`/`missing`/`stale` trigger requesting exactly the
  regions whose upstream slices are materialized, one run each, suppressed while open,
  empty not missing, a stale slice requested alone after its upstream rerun, a failed
  slice's evidence not requested twice; `updated` and `in-progress` slices, an unknown
  leaf's reason; a daily domain's latest closed day by default; plan refusals.
- Unit tests in `trigger.rs` and `retry.rs` for the rule and timing tables.
- `tests/fault_corpus.rs`: `conformance::faults::scenarios()` enumerates every crash point
  between admission, dispatch, completion and resolution, every truthful order of
  operator actions after it, and a lost commit or lost acknowledgement of each action. The
  runner keeps the truth the engine cannot see (did the body run) and fails on a dispatch
  that no recorded authorisation covers. `conformance::faults::checkpoint_scenarios()`
  does the same for a checkpoint task around the deferral commit, the cancellation of a
  waiting deferral and the re-entry claim, under both loss policies; its runner fails on
  a segment started cold or from any checkpoint but the latest committed. Both lists run
  on SQLite and PostgreSQL from their own test files.

Add a conformance case for every rule a backend could get wrong, and a decision test for
every rule it could not.

A case is a `(name, fn)` entry in its module's `cases()`; a new module adds one
`cases.extend` line to `conformance::cases`. Every backend runs the registry
through `conformance::run_every_case`, which fails unless the run executed every
registered case once and in order and no name is registered twice, so no case count
is kept anywhere. A case function or module left out of the registry is unused code
that `cargo clippy --workspace --all-targets -- -D warnings` refuses.

## Plan code and admission outputs

`PlanSpec.code` is an optional opaque string (bounded by `Limits::code_bytes`) stored with
the plan and covered by the revision digest. The kernel never interprets it; the worker's
program loader does (`flow_runtime::exec`). `Admission.outputs` carries the invocation's
declared output slots so a worker can build a well-formed envelope from the admission alone.

## Sources

A task captures from a source when `PlanSpec.sources` names it (`SourceSpec { parameter,
name }`; a missing name derives `FLOW.TASK` at submission, `SOURCE_NAME_REQUIRED` without
a flow). Submission adds the derived `(source, NAME, "")` scope, so guard 10 admits one
poll of a source at a time across the deployment. The claim's admission carries the
source's `Grant` (name, revision, cursor; revision 0 and no cursor before the first poll).

A capturing success must carry `Envelope.capture` (coverage `batch` or `empty`, the next
cursor, optional `range` and `gap` documents and the reported schema); the worker fails a
success without one (`output_contract`). `complete` loads the source under its scope
anchor (lock 8) and compares its revision with the granted one: a mismatch (an operator
reset ran) is `SOURCE_SUPERSEDED` and writes nothing; the worker then completes the same
commit as the failure class `source_superseded`, which an authored retry admits. Otherwise
the same transaction inserts the `source_poll` row at revision + 1, advances the source,
stores a reported schema once as `observed_schema` format `reported/1`, raises a
`source_gap` event for a gap, and adds the evidence facts `covered` (an empty poll) and
`changed` (a reported schema that differs from the previous one) to the success's facts
that gates (`{task, is}`) and ordered units read. An empty
poll excuses its required output slots and writes no materialization. A replayed
completion finds its poll by commit. `reset_source` (`rflow sources reset`) writes a
`reset` poll with the operator's actor and reason at the next revision, if the source is
still at the expected revision.

