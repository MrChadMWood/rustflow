# Configurable task policies for workers

**29 November 2026 | Proposed revision 3.2 | Design contract, not implemented behavior**

## 1. Decision and scope

RustFlow should support optional policies describing which tasks each worker can execute. Workers advertise their supported task definitions and execution capabilities through the shared backend; users can configure task groups, named pools, queues or explicit logical worker assignments. This is compatible with the existing PostgreSQL/SQLite architecture and preserves ordinary task execution.

The user's final clarification controls this revision: worker policy is task-based. There is no asset-to-worker assignment API, worker asset ownership, or asset write-scope abstraction in worker configuration. A task remains the execution unit whether it produces several assets, observes data, or involves no assets.

Keep shared claiming of compatible ready tasks as the zero-configuration default. Optional stable assignment can reduce competing claims and improve locality. It cannot guarantee single-node speed or remove the existing durable task lifecycle. PostgreSQL remains the shared authority, SQLite supports local testing, and S3 remains artifact/history storage. No worker-to-worker network, broker or mandatory resident RustFlow coordinator is added.

## 2. What a worker can execute

Use stable qualified task-definition identities, with the code/environment compatibility needed to execute the selected revision. Workers can describe supported definitions, task groups/tags, accepted queues, executor types and required runtime/integration capabilities. A configured profile can supply this information from installed definitions; users should not maintain a second copy of their DAG.

Support both useful questions through CLI/SDK:

- Which tasks can this worker execute, and why?
- Which available workers can execute this task revision, and what excludes the others?

Store accepted capability/registration revisions in PostgreSQL or SQLite, so answering these questions does not require inbound connections to workers. Advertisements are compatibility declarations, not proof that arbitrary user code will succeed. A backend reference does not install missing code, dependencies or credentials.

The effective eligible set is the intersection of worker-supported tasks, the task's configured routing selector, and required execution compatibility. Task policy may narrow eligibility; preference or work stealing cannot widen it. Default coverage can include all supported tasks. An optional strict mode can require explicit coverage of every task and explain missing routes before dispatch.

Named task groups are first-class selectors. A worker profile may allow whole groups instead of enumerating task names; all member tasks count. Adding a task to an allowed group updates eligibility through the accepted group definition, without editing each worker profile. The worker must still have the compatible code/runtime required to execute that task.

Expand groups to individual executable tasks. Reuse existing task-group identities where appropriate; grouping is neither a new execution unit nor an implicit dependency/concurrency limit. For nested groups, make direct-members versus recursive-descendants selection explicit. Several allowed groups form a union; an explicit exclusion removes a task from that union, and remaining hard routing/compatibility constraints still intersect it. Multiple group memberships must not silently merge contradictory routing rules: require deterministic precedence or an explicit resolution.

Deduplicate overlapping selector membership without creating duplicate task requests. Reject group cycles and missing references, and show why each task was included or excluded. A selected member with incompatible code/runtime remains visible with a reason; it does not silently disappear from the group.

Persist the group/membership revision used at admission. Group edits follow the same activation rules as routing changes: new claims validate applicable accepted membership; admitted tasks retain their recorded grants unless explicitly revoked. A membership update does not alter an invocation's pinned business code or input versions.

Distinguish contradictory configuration from temporary absence: an impossible task/pool combination is a validation/planning error; an offline eligible worker normally leaves work queued with an explanation. Neither silently sends work to an incompatible worker.

## 3. Three distinct controls

| Control | Meaning | Behavior |
|---|---|---|
| Hard task eligibility | Which workers may execute a task | Supported definition/revision, configured task route and required capabilities must all match |
| Soft preference | Which eligible worker is preferred | Locality, warm environments or load balance can rank eligible workers; configured fallback stays within that set |
| Exclusive scheduling ownership | Which worker incarnation currently admits tasks from a logical task domain | A backend owner record and generation govern new admissions; a hash or local configuration alone does not grant ownership |

A pool is a group of eligible workers. A queue is a route for work. Neither implies one active owner or one concurrent task. A worker may execute several independent tasks concurrently and participate in several pools.

Use stable logical worker slots separately from fresh process incarnations. Restarting a named worker does not restore its old task claims. Deployment-controlled registration binds the accepted capabilities to the participant; a caller-supplied eligible flag is insufficient. Placement policy is not hostile-worker security isolation: database permissions, execution credentials and sandboxing remain separate deployment controls.

For an explicitly named logical slot, reject a second live incarnation by default. An explicit replacement disables the old registration for new admissions and settles its admitted tasks through the normal drain/recovery rules; it does not silently revoke them. Ordinary automatically named workers do not need manual slot management.

## 4. Cover the actual executable task

Resolve one effective task route with deterministic defaults, inheritance and explicit override rules. Reject ambiguous overlapping hard routes instead of silently unioning allowed workers. An explicit task selector narrows, rather than overrides, required executor compatibility.

A non-subsettable MultiAsset function is one task invocation and needs one eligible executor for that invocation. Its outputs do not create separate worker policies. A graph or task group may distribute its constituent tasks when their ordinary dependencies permit it. Never split an indivisible function merely to fit worker capability lists.

Producer and consumer tasks can have different routes. The load task may read accepted landing outputs produced by extract on another worker; its route comes from load's task policy. Input artifacts, task definitions and required recovery information must remain available to every eligible replacement worker.

Plain tasks, checks, sensor/schedule evaluation, reconciliation and control work need documented defaults or explicit task/control profiles. Routing a reconciliation task to a capable worker does not authorize another execution of the protected business task. Task readiness, ordering, retry budgets, once-only admission and durable recovery holds remain the existing native rules, independent of worker placement.

## 5. Optional stable task assignment

For workloads that benefit from stronger separation, assign a stable task scheduling domain to a logical worker or eligible pool. A domain can be a named task group/queue or a versioned shard of task instances using an explicit routing key. Each invocation resolves to one domain. Task grouping and routing do not require any asset abstraction.

Validate that the tasks assigned to an owned domain have a possible common eligible owner under their task/capability rules. Otherwise split the routing domains, use shared mode or supply a compatible worker profile; do not strand individually runnable tasks behind an impossible exclusive owner. Temporary absence of a compatible owner remains a queue condition. Group/capability edits revalidate this condition.

Prefer a small explicit assignment table for deliberate fixed deployment plans. For elastic pools, fixed virtual shards and an optional versioned rendezvous/HRW mapping can propose owners with limited movement. Every participant must use the same accepted membership and mapping version. Keep the desired assignment separate from the applied ownership grant; hashing is placement, not synchronization. [S28]

The backend records the current domain owner incarnation, monotonic generation and active/draining state. Claiming a task validates the current owner generation and ordinary task predicates in one transaction. A local ready cache, stale membership view or desired assignment cannot grant dispatch authority.

Ownership concerns new admissions from the task domain. Every admitted task still has its own claim, attempt and completion identity. Moving domain ownership does not, by itself, invalidate a still-current task completion or authorize another attempt. Explicit task revocation/recovery advances the task's authority through the existing lifecycle.

Ordering-group co-location may improve locality, but a single worker is not a chronology guarantee. A Tuesday task still needs the configured accepted Monday evidence. Different task routes can interact through ordinary dependencies or configured task concurrency limits; routing alone does not establish business-operation independence.

## 6. Policy changes, failure and handoff

Publish capability and routing revisions atomically. The claim transaction validates their current accepted revisions, so a concurrent update and claim have a defined order. Queued work refreshes its route before admission; cached routing is only a hint. A pure placement edit does not change the pinned business definition or selected data versions.

Use drain-first as the ordinary reassignment behavior: stop new admissions for the affected route, let admitted work complete or enter its defined recovery state, then activate the replacement owner under a new domain generation. If a policy permits handoff while some admitted tasks remain active, expose that explicitly: their valid claims still govern completion, and the replacement cannot duplicate them. Old owner generations can never admit new work.

Routine route or capability changes do not reject a valid result solely because a selector changed after admission. Immediate removal of execution authority is a separate explicit task revocation/recovery action. It may fence native completion but cannot prove that paused user code or a remote request has stopped. Destination lookup, idempotency and fencing contracts retain their existing meaning. [S13]

Worker expiry, reassignment and a new task group must not reset logical operation IDs, consumer/input admission, retry budgets, predecessor evidence or manual recovery holds. An unresolved task may be inspected by a replacement while remaining ineligible to execute again. Task/domain generations must survive restore without reuse.

Hard pinning deliberately reduces availability: if the named worker is absent, work waits unless an eligible failover or explicit reassignment is configured. A new node helps immediately only with tasks it supports and is permitted to claim. Default shared mode retains the simple join-and-work experience.

## 7. Performance contract

Stable task assignment can reduce queue contention, repeated discovery, environment startup and cache misses. An owner may keep a rebuildable ready cache and reuse ordinary execution environments/connections while alive. This remains compatible with ephemeral workers because authoritative state is durable outside the process.

Permit bounded batch claims/prefetch and batched renewals. A combined command may accept a completion and admit newly eligible work when all normal predicates are satisfied in that transaction. Every task has durable admission before execution and accepted completion before success is acknowledged or used as a dependency. Do not turn a local queue or a batch of uncommitted outcomes into the sole record of progress.

Do not weaken accepted-commit durability for a faster benchmark. PostgreSQL documents the possible loss of recently acknowledged transactions under asynchronous commit; that is a different guarantee from this plan. [S30]

Partition-local execution research motivates reducing coordination for independent work. H-Store concerns partitioned in-memory transaction processing, not RustFlow task execution, shared artifacts or external warehouses; its results are an analogy, not a RustFlow benchmark. [S29]

PostgreSQL round trips/WAL, task duration, artifact I/O, environment startup, cross-task dependencies, skew and downstream capacity remain costs. Independent task groups may approach the per-worker throughput of a single PostgreSQL worker when useful work dominates coordination, but this must be measured. A busy route can become a bottleneck; policies should expose queue age, owner utilization and blocked reasons, with deliberate rebalancing available.

Compare local SQLite, one PostgreSQL worker, shared multiworker claiming, task affinity and owned task domains. Keep workload, durability and execution environment equivalent where comparison applies. Measure per-worker throughput, claim/complete p50/p95/p99, database CPU/WAL/lock waits, queue age/fairness, retries, artifact traffic, capability mismatches, drain/reassignment cost and failure recovery. No single-node-equivalence or linear-scaling guarantee is made.

## 8. Example policy shape

This illustrates semantics; it is not a finalized configuration API.

    task_groups:
      ingestion:
        tasks: [pipeline.extract]
      loading:
        tasks: [pipeline.load]
    worker_profiles:
      extractors:
        pool: extractors
        supports_task_groups: [ingestion]
      loaders:
        pool: loaders
        supports_task_groups: [loading]
    task_placement:
      default: shared
      routes:
        - task_groups: [ingestion]
          pool: extractors
          mode: shared
        - task_groups: [loading]
          pool: loaders
          mode: owned
          domain: load_tasks

Workers started with extractors can claim tasks in ingestion; workers with loaders can claim tasks in loading. Adding another extraction task to ingestion makes it eligible for extractor workers once its compatible definition is available. The load_tasks domain has one current admitting owner drawn from the loader pool, with eligible replacements available. One local worker can advertise both groups. The same task definitions and asset metadata remain usable in each deployment.

The task_placement block is optional. Group membership and worker profiles alone provide group-based eligibility; add explicit routes or owned mode only when that control is useful.

A minimal public surface starts workers with a named profile and offers task/worker compatibility inspection, route explanation, policy validation and drain/reassign operations. Internal membership revisions and ownership generations remain automatic. Users do not edit ownership rows or configure assets for worker placement.

## 9. Acceptance cases

| Case | Required result |
|---|---|
| WP01: default shared mode | Compatible new workers participate without custom routing |
| WP02: task capability | A worker supporting extract alone cannot claim load |
| WP03: hard policy and preference | Fallback/work stealing stays within the eligible task set |
| WP04: executable unit | A non-subsettable MultiAsset invocation uses one eligible worker, without output routing rules |
| WP05: cross-worker dependency | Load consumes accepted extract outputs under its own task route |
| WP06: compatibility query | Worker-to-task and task-to-worker queries explain definition/runtime/configuration mismatches |
| WP07: configured coverage | Missing strict coverage, contradictory routes or an owned domain without a common eligible profile are explained; an offline eligible worker queues work |
| WP08: ordered reassignment | Moving a task group preserves predecessor evidence and initial boundaries |
| WP09: stale domain owner | An old domain epoch cannot admit tasks; existing valid task completion follows its own claim |
| WP10: drain and capability update | New claims use current policy; ordinary changes retain admitted grants; explicit revocation uses task recovery |
| WP11: no-repeat recovery | Worker/pool/route changes and regrouping do not clear protected admission or holds |
| WP12: hard pin and failover | Work waits or uses only configured eligible reassignment; it never fails open |
| WP13: task/control defaults | No-asset tasks, checks, sensor/schedule evaluation and reconciliation have usable documented routes |
| WP14: registration/restart | Fresh incarnations, accepted capabilities and duplicate logical-slot handling prevent stale admission |
| WP15: durable progress | A local queue or batch crash cannot lose acknowledged task outcomes or execute before durable admission |
| WP16: measured execution | Shared/affinity/owned modes are compared under equal durability, including skew and takeover |
| WP17: group expansion | All compatible member tasks qualify without per-worker task edits; nested scope, allowed-group union and explicit exclusions behave as configured |
| WP18: membership change | Overlapping routes are resolved explicitly; concurrent group edits and claims use accepted revisions without changing admitted task authority |

These are required design acceptance scenarios, not executed tests or measured performance results.
