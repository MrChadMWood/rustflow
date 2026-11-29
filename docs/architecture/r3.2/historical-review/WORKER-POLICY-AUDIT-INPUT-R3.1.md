# Task-based worker policy: independent correctness audit

**29 November 2026 — revised for both user corrections. Design review only; no product code, backend test, or benchmark executed.**

## 1. Recommendation and scope

Workers should have a configurable policy describing **which tasks they can execute**, and RustFlow should be able to ask a worker, or inspect its registered description, whether it supports a particular task. **Named task groups are first-class selectors:** assigning a worker a group selects all of that group's member tasks. Pools, tags or queues can provide additional configuration. The native task-claim command checks the effective task policy before authorizing execution.

This is a task-based feature. Its configuration and protocol need no asset assignment, asset ownership or asset-write-scope abstraction. Existing asset semantics, where present elsewhere in the plan, remain separate and unchanged. Existing task claims, ordering, retry/admission and manual recovery rules continue to govern execution.

Keep the ordinary default: any compatible worker may execute eligible ready tasks unless a narrower task policy is configured. Generate task-support information from loaded project definitions and the execution environment where possible, so users need not maintain another exhaustive registry by hand.

| Concept | Contract |
|---|---|
| Supported-task declaration | The worker reports supported executable task definitions/revisions or compatible families, runtimes and capabilities. |
| Hard task policy | A task can be newly claimed only by a supporting worker allowed by its configured task/group/pool constraints. |
| Soft affinity | Prefer one eligible worker for warmed environments, cache or prior context; another eligible worker may execute the task. |
| Optional task-queue ownership | One worker incarnation may acquire new task claims from a configured logical group/shard while its ownership epoch is current. Every task still has its own durable claim and outcome. |

Hard task policy is the minimal initial delivery. Soft affinity and queue ownership are optional optimizations. Neither implies that supported tasks are ready now, that repeated execution is allowed, or that earlier execution has stopped.

## 2. What a worker can answer

### 2.1 Task support must identify the executable contract

Ask about a pinned task execution specification: namespaced task definition identity, required code/definition revision or supported compatibility contract, executor/runtime and relevant capabilities. A display name such as `load` is insufficient if two workers have incompatible definitions under that name. This follows the baseline's immutable execution revision and compatible-environment requirements. [P §§3, 6.1, 12; R §1]

A worker can support concrete definitions, task families or named groups. Group/wildcard semantics must specify namespace and revision handling; matching a name does not automatically establish compatibility with every future version. Dynamic mapped children reuse their executable definition's support rule while retaining stable mapping/invocation identities. TaskGroup and graph authoring wrappers need not become new executable units. [P §6.1]

An illustrative operation is `can_execute(worker, task_spec)`, with supported/unsupported/currently-unavailable and an explanation. Reasons can include missing definition, incompatible revision/runtime, missing capability, a draining worker, or a hard placement mismatch. Ability and current capacity remain distinguishable: a worker can support a task while all execution slots are occupied.

Workers may publish versioned descriptors into the existing PostgreSQL/SQLite backend. Local introspection can verify loaded definitions and environment. The design needs no mandatory worker-to-worker network, synchronous remote callback inside a database transaction, extra broker, or new resident coordinator.

### 2.2 Separate support from authorization to start

For task invocation `t` and registered worker incarnation `w`:

`eligible(w,t) = supports(w, pinned_task_spec(t)) AND matches_task_policy(w,t)`

When queue ownership is enabled, the current-owner predicate narrows that set. Affinity ranks only eligible candidates.

`claimable(w,t) = eligible(w,t) AND existing_task_dispatch_conditions(t)`

The latter are the plan's established readiness, prerequisite/order, retry/admission and manual recovery conditions. A positive support answer is advisory until the native task claim succeeds. A sole supporting worker still cannot bypass these conditions. [P §§5.1–5.3, 6.5; R §§2, 4.3–4.5]

Selectors can refer to stable worker slots, task groups, pools or capability requirements. Define deterministic defaults and inheritance, and combine independent hard restrictions conjunctively. An empty configured eligible set yields a configuration explanation; an eligible set with no available worker waits visibly. Neither silently falls back outside the hard policy.

A deployment default can cover all executable tasks, including plain functions. A configured queue is a scheduling classification over durable task identities, not a new source of truth for whether a task exists or succeeded.

### 2.3 Named groups and membership

Store named task groups with versioned membership. A worker policy such as allowed groups `extract_jobs` and `maintenance` expands to the **union of all member executable task definitions**, with no need for a second per-task allow entry. A task present in both groups is one selected task definition, not two execution requests. Different workers may select overlapping groups; their ordinary task claims arbitrate each invocation.

Support nested groups by a documented transitive closure, rejecting membership cycles and missing references. Expand membership to individual executable definitions and evaluate normal task compatibility, readiness and dependencies for each invocation. Selecting a group neither executes an authoring wrapper nor means all its members start simultaneously. Every member counts in the assignment and support explanation; unsupported members are reported explicitly rather than silently omitted. Independent hard task/runtime restrictions remain conjunctive with this union of allowed group members.

Membership changes use the same admission revision rules as worker policy changes: newly added members enter future claim selection, removed members leave it, and valid admitted tasks can drain under their recorded membership/policy revision. Claims validate one active group membership snapshot and cannot combine old nested membership with new policy. Record the group revision and membership path in explain output. A rename or regrouping changes no task-operation, retry/admission or recovery identity.

Named group selection is independent of optional exclusive queue ownership. Overlapping groups do not automatically create several owners for a task; ownership, if enabled, requires the single deterministic domain rule in section 5.

### 2.4 Trusted registration and revisions

Bind descriptors to an authenticated registered participant, a fresh worker incarnation, and a support/membership revision. Keep an optional stable worker slot separate from incarnation. Restarting the slot does not inherit the previous process's task claims. If the slot is exclusive, duplicate live registrations cannot both masquerade as its one owner.

A worker's reported support is a compatibility assertion. Deployment-controlled registration determines which restricted pools/roles it may claim; a self-reported label alone should not grant those rights. Preserve the baseline's cooperative authenticated-participant trust model. This is scheduling policy, not an isolation guarantee against a worker with unrestricted authority to rewrite the control database. [R §1]

Record the support descriptor, effective task policy, registered incarnation/membership revision and optional queue-owner epoch used by a claim. Explain why the worker qualified. Heartbeats, cached support answers and local queue entries remain hints.

## 3. Actual task boundaries

Plain functions, checks, sensor evaluations and task functions that happen to produce assets use the same task-support mechanism. No new asset field is required in their worker policy.

A MultiAsset function remains one executable task. A supporting worker runs the complete legal invocation. Selecting one output still follows the baseline's declared safe-subset or full-function expansion rules; it does not split one function across workers. Worker policy is evaluated for that executable task contract, without deriving new eligibility restrictions from its outputs. [P §8.2]

For the worked case, a worker can advertise support for `extract`, another for `load`, and a third for both. Their supported runtimes, adapters and task identities determine placement. Each eligible worker must have access to the inputs, artifacts and recovery state required by its task contract. [P §§3, 12; W §1]

Checks and sensor/schedule evaluations can have their own task groups or a control-task default. Supporting an evaluation does not require supporting every task it requests. Trigger cursor, logical occurrence and durable outbox rules continue unchanged. [P §8.4; R §2, Triggers]

Reconciliation can be a distinct supported task capability, such as looking up a previous remote operation. It must remain possible on a surviving suitable worker when the former executor is absent. Native operator resolution remains available independently of that executor. Capability to reconcile does not authorize resubmission of the business operation.

## 4. Claim, updates and recovery

### 4.1 Extend the native claim

The existing short PostgreSQL/SQLite claim transaction should:

1. Validate the pinned executable task specification, worker incarnation, current support descriptor and hard task policy.
2. Validate current queue-owner authority if configured.
3. Validate all existing task dispatch conditions, including prerequisite/order, retry/admission and manual recovery status.
4. Assign the fresh attempt/task epoch, retain eligibility evidence, and record dispatch intent using the existing atomic command.
5. Commit before user code executes.

An eligibility failure does not consume once-only authorization. A worker callback is not run inside the transaction. Support/policy activation and claim must linearize: the claim is admitted before activation under the old revision, or it satisfies the new revision. An old `can_execute` answer or prefetched local item cannot authorize a later stale-policy claim. [R §2]

### 4.2 Ordinary changes and explicit revocation

**Queued work:** refresh eligibility under the active descriptor and policy before a new claim. If planning cached a route, invalidate/replan that route when necessary. Changing placement does not create another logical task operation or reset retry budget.

**Admitted work:** ordinary policy/support changes drain valid existing attempts under their recorded executable contract. A worker may stop accepting new instances of task T while finishing an already admitted T. A valid completion is still governed by its current invocation, attempt, worker incarnation and task epoch. Removing T from the advertised support list alone does not reject that completion. Do not unload its required environment during draining.

**Explicit task revocation:** use a separate native cancellation/fencing/recovery action. It establishes the winner if revocation races completion and can reject a stale completion afterward. It cannot establish that external computation stopped or that another execution is permitted. Existing recovery rules decide the next action.

**Stable history:** worker slot, pool, queue, capability revision and shard map never implicitly change operation identity, retry/admission history, accepted predecessor evidence or manual recovery state. A task rename/code rollout cannot create a fresh logical operation solely to evade a retained admission or hold. Deliberate reprocessing remains a separately recorded decision. [R §§1, 2, 4.3–4.5]

## 5. Optional exclusive task-queue ownership

### 5.1 Keep the domain small and unambiguous

Assign each executable invocation **one deterministic task-scheduling domain**, or none. A domain is a configured task group or shard with a stable namespaced key and a versioned assignment rule. It grants queue-admission responsibility. Its contract requires no asset protection or asset-derived ownership.

The group can reflect a useful locality boundary or an ordered task stream. Co-location still does not establish chronology: every task needs its normal predecessor evidence. One worker capable of Monday and Tuesday cannot start Tuesday merely because Monday appears earlier in its local queue. [P §6.5; R §4.3]

Reject ambiguous grouping that would require one invocation to be dispatched through multiple independently owned domains. The owner must support the tasks assigned to it. If a configured exclusive group has known incompatible task requirements with no possible common worker, change the grouping or omit ownership; do not weaken task support. Unsupported new tasks remain visibly blocked.

### 5.2 Owner epochs gate new claims

Persist domain key, current owner incarnation, monotonically advancing owner epoch and lease/drain state in PostgreSQL/SQLite. A claim checks the current domain assignment and owner epoch. Each admitted task then retains its own attempt, claim, dispatch authorization and durable outcome.

**Normal drain/handoff:** the outgoing owner stops obtaining new claims and finishes already admitted tasks. The incoming owner acquires the next owner epoch. If the chosen handoff permits old admitted tasks to finish after assignment changes, their completions remain valid while their own task claims remain current. Ownership changes alone do not invalidate those claims.

**Failure takeover:** advancing the domain epoch prevents the old worker from obtaining new claims. Its previously admitted tasks follow their existing lease and recovery protocol. Taking over the queue does not transfer those task claims or authorize duplicate dispatch. The new owner may claim other eligible ready tasks whose existing conditions permit execution.

**Explicit task revocation:** if an old task itself must lose completion authority, perform the separate task fencing/recovery transition. Record the distinction between changing who may claim future work and revoking an admitted attempt.

This is exclusive scheduling admission. It is not a guarantee that a delayed process, remote request or already authorized physical execution has stopped. A positive owner lease or timeout cannot resolve that uncertainty. [R §§2, 4.4–4.6]

### 5.3 Remapping and per-task durability

Changing shard membership must atomically activate a new authoritative assignment version or fence old admissions. The same invocation cannot gain independent old/new-domain claim paths. Ordinary task-claim uniqueness is still required. Retain operation identities, admissions, ordering evidence and nonexpiring recovery holds across owner expiry, pool renames and every remap.

Ownership may reduce queue scanning, repeated setup and local scheduling overhead. It cannot accept success only in memory, infer predecessor acceptance from local execution order, or defer all task outcomes until the owner relinquishes the queue. Every task keeps its own durable admission and accepted result even if backend operations are later batched.

## 6. Concrete minimal document edits

| Destination | Required change |
|---|---|
| `REVISED-PLAN.md` §3 | Describe workers with advertised task support and optional task execution policy. Retain the default of any compatible worker. |
| §5, new worker-policy subsection | Define support descriptors, trusted registration, hard task policy, optional affinity/queue ownership, and current-revision checks at claim. |
| §§6.1–6.3 | Add first-class named groups with versioned membership, union/deduplication and transitive nested expansion; reject cycles/missing references. Support/explain lists all member definitions, group paths/revisions, runtime/capabilities, unavailable workers and existing execution/recovery reasons. |
| §6.5 | State that task-stream co-location preserves the normal prerequisite/order checks. |
| §8.4 | Explain that executable sensor/control tasks have their own support policy, independent of tasks they request; keep trigger/outbox rules. |
| §13 | Add registration/policy evidence to M1 commands and ordinary support/configuration/explain to the vertical slice. Measure optional affinity and queue ownership before promising performance gains. |
| `PROTOCOLS.md` §§1–2 | Record support/member/policy revisions and optional owner epoch; validate at new claim. Distinguish owner handoff from task revocation and preserve valid draining completions. |
| `PROTOCOLS.md` §4 | State that task reassignment, capability/pool changes and owner expiry cannot reset order, retry/admission or manual recovery status. |
| `WORKFLOW-CASE-STUDY.md` §1 | Example workers support `extract`, `load`, or both. Their task policies and runtime requirements explain assignment. Existing example behavior remains unchanged. |

Suggested concise invariant:

> A worker policy describes which executable tasks that worker can claim. A successful support match does not override the task's existing readiness, ordering, retry/admission or recovery conditions. Reassignment and queue ownership changes preserve the task's identities and accepted history. Ordinary handoff permits valid admitted tasks to drain; explicit task revocation is a separate native action.

## 7. Acceptance cases

These are proposed requirements, not passing tests. Exercise logical behavior with SQLite and PostgreSQL, and actual concurrent claim/update/ownership races with PostgreSQL.

| ID | Scenario | Required result |
|---|---|---|
| T01 | Assign workers named task groups containing `extract`, `load` and plain functions, with no per-task allow entries. | Every member task enters assignment; each executable invocation follows normal support/readiness checks. Unsupported members are explained, not silently omitted. No asset configuration is needed. |
| T02 | Use nested groups, a task in two groups, a missing group reference and a membership cycle; include same-name incompatible task revisions and mapped children. | Valid transitive membership expands and deduplicates definitions. Missing references/cycles are rejected. Support checks the pinned executable contract; children retain stable invocation identities. |
| T03 | A worker selects several overlapping allowed groups but is outside a task's independent hard pool; a preferred eligible worker is unavailable. | Allowed groups select their union; hard requirements still apply. Overlap causes no duplicate invocation. Soft affinity falls back only to eligible workers. |
| T04 | One supported function produces multiple outputs; select one output with and without a declared subset contract. | The baseline's legal executable invocation stays one task. No asset-based eligibility intersection or split-worker execution is introduced. |
| T05 | A sensor/control worker requests tasks supported only by other workers. | Evaluation and requested tasks use their own support rules. Existing cursor/outbox deduplication and accepted request identity remain intact. |
| T06 | Two eligible workers claim the same task, including after a queue/shard change. | Native task-claim arbitration selects one current attempt. Independent task invocations can still proceed under their existing rules. |
| T07 | Move an ordered task stream while a required predecessor is pending, failed or manually held. | The successor follows its configured wait/skip/fail behavior. Co-location, reassignment or local queue order cannot satisfy the predecessor. |
| T08 | A cached support answer races support/policy changes or addition/removal of nested group members. | Claim validates one active descriptor/policy/membership snapshot. New members enter future selection, removed members leave it, and stale answers cannot authorize new claims. Rejected eligibility consumes no admission. |
| T09 | Stop advertising a task while its previously admitted attempt is running. | New claims obey the update; the old task drains under its pinned contract. A valid completion is not rejected solely because of the advertisement change. |
| T10 | Explicitly revoke an admitted task while completion races. | Defined native arbitration selects the winner. Fenced completion is rejected and existing recovery rules apply; revocation does not imply safe repeat. |
| T11 | A queue owner pauses and is replaced, then returns with unadmitted local work and an already admitted task. | It cannot obtain new claims under the old owner epoch. Its admitted task may complete only under its still-current task authority; owner takeover alone neither transfers nor revokes that claim. |
| T12 | Change worker/pool/task group after uncertain once-only dispatch, completed once-only execution, or a protected operation regrouping. | Existing admissions and nonexpiring manual holds persist. Reassignment, task packaging and new queue identities cannot authorize repetition. |
| T13 | Change shard count/map while claims exist and select overlapping named groups; introduce a task the owner cannot execute. | One explicit ownership domain per invocation prevents independent old/new admission paths or multiple implied owners. Unsupported tasks remain blocked; incompatible ownership groups require valid configuration. |
| T14 | Restart a worker slot, spoof restricted pool labels, duplicate an exclusive registration and send delayed old-incarnation requests. | New incarnation does not inherit claims. Trusted membership prevents label escalation. Stale claims and explicitly fenced task completions are rejected. |
| T15 | A queue owner prefetched unadmitted work before backend loss; an earlier completion committed but lost its acknowledgement. | Local support/ownership does not replace durable task admission or acceptance. Commit lookup recovers the prior result without duplicate dispatch. Existing order/admission/recovery state survives. |

Also exercise recovery lookup on a surviving supporting worker while the original executor is unavailable; it may reconcile the prior operation without gaining automatic permission to execute it again.

## 8. Performance expectation

Task policy can reduce wasted candidate scans, unsupported claims, runtime preparation and avoidable movement. Narrow pools or coarse queue domains can also strand capacity and create skew. Keep the efficiency goal measurable rather than promise single-node speed.

Compare one PostgreSQL worker, several unrestricted compatible workers, task-filtered workers and optional queue ownership under the same workloads. Keep SQLite local measurements as a separate baseline. Include tiny/long tasks, heterogeneous runtimes, warm/cold workers, skewed task families, ordered streams, owner loss and policy changes.

Measure throughput, queue delay, task duration, claim/complete latency, backend transactions/CPU, failed claims, data movement, utilization and recovery delay. Every comparison must retain durable per-task admission/acceptance and the same existing execution/recovery conditions. [P §4.6]

## Source documents

- **P:** `/workspace/scratch/a5c699ad9641/review/worker-policy-input/rustflow-plan-review-2026-11-29-r3.1/REVISED-PLAN.md`.
- **R:** `/workspace/scratch/a5c699ad9641/review/worker-policy-input/rustflow-plan-review-2026-11-29-r3.1/PROTOCOLS.md`.
- **W:** `/workspace/scratch/a5c699ad9641/review/worker-policy-input/rustflow-plan-review-2026-11-29-r3.1/WORKFLOW-CASE-STUDY.md`.

Recommendations follow the supplied proposed task contracts and both user corrections. No implemented support or measured performance is asserted. The worker feature adds no asset routing, ownership or write-scope configuration.
