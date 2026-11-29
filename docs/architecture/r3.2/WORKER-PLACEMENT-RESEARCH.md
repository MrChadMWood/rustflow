# Declared task capabilities and optional stable worker assignment for RustFlow

Research note, 29 November 2026. Revised for the user's clarification that workers have policies declaring which tasks they can execute. Recommendations for the proposed design, not findings about implemented behavior or measured performance. Scope: PostgreSQL shared coordination, SQLite local coordination, immutable shared artifacts, no worker peer protocol or additional coordination service. Reviewed the revision 3.1 `REVISED-PLAN.md` and `PROTOCOLS.md` supplied in the review packet.

## Recommendation

Let workers declare their executable task capabilities, eligible task groups and accepted queues, and make that inventory queryable. Match each task invocation's requirements against those declarations. Add optional stable affinity for selected task scheduling domains; introduce exclusive logical-shard ownership only for workloads that benefit from less competing scheduling work, warmer local state, or a single admission point per domain. Retain the existing durable task claims. Default ordinary tasks to any compatible worker. Domain ownership controls new admissions; already admitted tasks remain governed by their own current claims.

This can plausibly improve scheduler efficiency and cache reuse. It cannot by itself deliver single-node latency with a remote control database. PostgreSQL commits, external systems, immutable artifact publication, cross-domain dependencies and serial hot targets remain on relevant paths. No cited paper establishes a RustFlow speedup.

## Keep four contracts separate

| Contract | Meaning | Recommended behavior |
|---|---|---|
| Eligibility | Which workers may execute this task invocation? | Declared supported task definitions/revisions or task groups, accepted queues and executor/environment compatibility. An empty set produces an explainable blocked state. |
| Affinity | Which eligible worker is preferred? | Optional stable task scheduling key, with a declared fallback policy. A preference is not exclusivity. |
| Domain ownership | Which worker may admit new work for a task scheduling shard/domain? | Optional PostgreSQL-owned record with owner incarnation, epoch, state and deadline. The applied ownership record, not a locally computed hash, grants new-admission authority. |
| Task authority | Which admitted attempt may renew its claim or accept a result? | Preserve the task's own claim, attempt epoch, owner incarnation and lifecycle rules. Domain reassignment does not implicitly revoke that claim. |

Exclusive domain ownership alone does not serialize tasks launched by that owner, establish chronological predecessor order, authorize repeating a once-only task, or decide a task's result. Task claim, order, retry and manual-recovery rules remain separate native lifecycle constraints. Changing a worker policy or domain assignment affects new admissions; an already admitted task continues under its current claim unless an explicit lifecycle action revokes it.

## Queryable worker task capabilities

A worker should register its fresh incarnation and a versioned capability declaration in PostgreSQL: supported task definitions/revision contracts or configured task groups, accepted queues, executor kinds and compatible runtime/environment references. Pool/labels may refine that match. Ordinary broad-capability workers can use a simple default declaration; specialized workers can restrict the task groups or queues they accept.

Expose queries answering both “which task definitions can this worker execute?” and “which workers are compatible with this task invocation?”, with reasons for mismatch. A declaration of compatibility differs from being ready to start now: dependency evidence, capacity, ordered predecessors, once-only admission and manual-recovery conditions are separate checks. Stale membership or capability advertisements do not authorize execution. Validate the applicable capability/registration revision and incarnation during claim admission; any runtime preflight failure becomes a visible incompatibility or task-start failure under the existing contract.

Workers publish or refresh these declarations through their outbound PostgreSQL connection. Inspection reads the registry; it does not require direct worker-to-worker RPC, inbound worker ports, or per-task peer discovery. A queue or task-group name selects candidates; the current task claim and lifecycle checks determine admission and execution authority.

## What the five primary sources establish

1. **Name-based mapping.** Thaler and Ravishankar's HRW algorithm ranks servers by an object/server-derived value, preserves affinity and limits reassignment when membership changes. Its model assumes a shared view of the server set. This supports using rendezvous hashing for a preferred placement; it does not supply durable ownership, failure detection or fencing. The paper's cache/request workload also assumes a single object's load fits one server. [R1] 
2. **Fencing at the recipient.** Chubby describes delayed requests from a previous lock holder and passes a generation-bearing sequencer to the recipient, which checks validity and rejects invalid requests. This is the relevant lesson for RustFlow: a PostgreSQL task-claim epoch can protect native acceptance, but it does not stop an arbitrary external destination from accepting an old request. No Chubby service is proposed. [R2] 
3. **The bounded database analogy.** H-Store places partitioned in-memory data behind single-threaded engines and describes the lower coordination needs of transactions whose queries fit one site, apart from replication. The authors contrast that with work spanning sites. This supports investigating locality; it does not justify importing its OLTP results into an orchestrator running arbitrary long-lived code and external jobs. RustFlow's shared PostgreSQL control plane remains a materially different design. [R3] 
4. **Queue claims.** PostgreSQL explicitly identifies `SKIP LOCKED` as useful for multiple consumers of a queue-like table while warning that it yields an inconsistent view and only changes row-lock handling. Use it for bounded candidate selection, not to prove that all prerequisites or all work have been observed. [R4] 
5. **Durability has cost.** PostgreSQL documents that synchronous commit waits for WAL persistence and that asynchronous commit can lose acknowledged transactions after a crash. It specifically cautions against asynchronous commit when clients take external action assuming the transaction will be remembered. Placement is not a reason to weaken RustFlow's durable admission/accepted-outcome contract. [R5] 

The rest of this note is a design recommendation inferred for the supplied RustFlow architecture, rather than a claim that these papers prescribe this protocol.

## Minimal mapping and ownership choices

**Use a stable task scheduling domain when ownership is enabled.** Start with a named task group, queue or declared task family. Where useful, shard its task invocations using a canonical, explicit task-routing key, such as `(scheduling domain, task routing parameter)`, then compute `shard = H_v(key) mod S_v`. Here `S_v` is a bounded, versioned logical shard count, independent of the live worker count. Changing it is a migration. Explicit named queue/domain assignments are also reasonable where operators already know the desired split. Keep enough scheduling units to redistribute useful work; do not promise that hashing equal numbers of keys balances unequal task cost.

Map those shards to eligible logical worker slots by either a small explicit assignment table or unweighted HRW: choose the eligible slot with maximum `H_v(shard_id, slot_id)`, with a deterministic tie-break. Prefer the explicit table for a small heterogeneous deployment and HRW for automatic, relatively uniform placement. Do not initially implement both a ring and rendezvous, or invent weighted balancing without a measured need. Use stable logical slot IDs for placement and fresh process incarnation IDs for authority. A restarted process must never inherit a previous process's claim simply by reusing its placement name.

**Persist desired and applied placement separately.** Desired mapping may be calculated from a PostgreSQL membership, task-capability and scheduling-policy revision. Applied assignment records control who may admit new tasks now. A membership or capability change requests a handoff when required; it does not transfer or revoke already admitted task claims. Any compatible worker can advance a small compare-and-swap/locked-row transition against the expected revision, so a permanent RustFlow leader is unnecessary. Rate-limit moves and preserve unaffected applied assignments during churn.

**Preserve the existing task protocol.** In a short PostgreSQL transaction, a worker validates its current assignment, declared task capabilities, hard eligibility and applicable revisions; selects bounded ready candidates; validates the applicable predecessor, retry, once-only and manual-recovery conditions; then commits individual durable attempt/dispatch records. Admission must serialize with domain handoff: a cached owner read followed by an unrelated task insert is not a sufficient atomic check. Execution stays outside the transaction.

After admission, the task's own current claim governs renewal and result acceptance. Validate the invocation/attempt identity, task-claim epoch, worker incarnation and allowed lifecycle state at the normal task transaction boundary. The scheduling-domain epoch is not a completion predicate for already admitted work. An explicit cancellation, revocation or recovery action may change that task claim under its own lifecycle rules; a scheduling reassignment alone does not.

Bound claim batches to available execution capacity. Persist every claimed task's attempt identity even if several claims share one transaction. Do not preclaim an entire backlog, keep a database transaction open during task execution, or let a local ready queue become the only record of dispatchable work. A later optimization may batch renewals and independent acceptance records; its crash boundary and per-task outcomes must remain explicit.

**Resolve compatibility per task invocation.** One invocation needs a worker that satisfies its complete declared task execution requirements. If hard requirements conflict, explain the conflict before dispatch. Dependencies across task queues continue through the same durable result/readiness model. Optional domain assignment affects admission selection; successful execution, retries and manual resolution keep their existing task-level meanings.

## Safe drain, reassignment and failure recovery

1. **Request movement durably.** Record the desired target and place the applied owner into `DRAINING` in PostgreSQL. Stop granting new admissions under that ownership. Workers may finish and renew already admitted tasks under those tasks' own current claims.
2. **Reach a stated handoff condition.** Normal drain can wait for admitted tasks to complete or be settled through existing task lifecycle operations. Work demonstrably never admitted/dispatched may remain or return to ready. An admitted task with uncertain dispatch is not presumed unstarted. Expose active attempts and manual-recovery status so operators can see why draining remains incomplete.
3. **Transfer new-admission authority atomically.** Advance the domain ownership epoch and install the new owner incarnation at the agreed handoff boundary. Task admission and domain handoff arbitrate through the authoritative assignment record. Existing admitted tasks keep their claims; the handoff does not reject their otherwise valid completion. Changing a policy label or desired map alone must not bypass the admission transition. Independent domains may move in separate short transactions.
4. **Recover existing tasks before repeating them.** Domain reassignment does not imply repetition. New attempts require the task's normal retry/recovery decision, and once-only admission and manual-recovery conditions survive. Destination operation IDs remain stable where deduplication or lookup is the task's recovery mechanism.
5. **Keep the external-effect limit explicit.** An old process can resume after its task claim expires or is revoked. The task-claim check rejects its stale native completion; changing only the scheduling domain does not make a still-current task claim stale. External effects follow the executor/task's existing stop, deduplication and reconciliation contract. A timeout or ownership-table update is not proof that physical effects have stopped.

Use authoritative backend time and explicit predicates for expiry where practical. Workers that lose coordination access should stop admitting new tasks and follow the executor's existing contract for already admitted tasks. A worker heartbeat is evidence for recovery scheduling; the task's current claim governs native completion. Keep the current restore-incarnation rule so restored epochs cannot make surviving old workers current again.

## Expected benefits, limits and measurements

The useful hypothesis is **less redundant scheduling work per useful task**, plus locality where the execution actually reuses environments, connections, metadata or immutable artifact caches. Exclusive shard ownership can narrow queue scans and make admission work local to one owner between durable transitions. Version-pinned or invalidatable caches are needed wherever decisions depend on mutable control state. It is not safe to eliminate the commit that authorizes a side effect or accepts an externally visible result merely because work stays on one machine.

Measure against three named baselines: local SQLite, one worker using PostgreSQL with the same durability contract, and multiple PostgreSQL workers without affinity. Then compare affinity and exclusive ownership under identical CPU, network, database, artifacts and failure assumptions. Local SQLite versus remote PostgreSQL alone confounds placement with backend and RTT changes.

| Measure | What it resolves |
|---|---|
| Useful completions/second; p50/p95/p99 ready-to-start and completion-acceptance latency | Whether placement improves throughput and tail latency, rather than only one internal counter. |
| SQL statements/round trips and durable transactions per task; DB CPU, WAL bytes/flush time, lock waits, rows scanned and rejected claim attempts | Whether redundant scheduling falls, and where the shared control plane saturates. |
| Cache hits, artifact bytes, environment startup and connection setup time | Whether actual locality exists. |
| Per-task-group and per-shard queue age, weighted work, worker utilization, unmatched tasks and hottest-domain service time | Whether capability restrictions or affinity strand capacity or create skew. |
| Drain time, reassigned fraction, time to resume, recovery backlog and late completions rejected | Whether rebalancing and failure behavior remain useful and safe. |

Include short and long tasks, wide DAGs, narrow dependency chains, hot task groups, dependencies across task queues, heterogeneous task capabilities, capability changes, worker churn and backend delay/unavailability. A sequential dependency chain retains its required network/commit steps. A task group with required serial ordering is bounded by its service rate; adding workers does not remove that ordering constraint. A workload dominated by external execution may show little end-to-end improvement despite better scheduler efficiency. Batching can amortize overhead but changes latency and recovery granularity, so report batch size and those effects.

Avoid numerical speedup targets until those measurements exist. A defensible objective is near-local *execution efficiency for independent tasks within compatible scheduling domains*, with separately reported control-plane overhead and declared durability/failure behavior. “Single-node performance horizontally” is otherwise too ambiguous to test.

## Reference register

| ID | Primary source and URL | Relevant location and retrieval citation |
|---|---|---|
| R1 | David G. Thaler and Chinya V. Ravishankar, *Using Name-Based Mappings to Increase Hit Rates*, IEEE/ACM Transactions on Networking 6(1), 1998. [Author-hosted PDF](https://www.cs.ucr.edu/~ravi/Papers/Jrnl/HRW98.pdf) | Section I assumptions; Sections IV–V, especially HRW and minimal disruption.  |
| R2 | Mike Burrows, *The Chubby lock service for loosely-coupled distributed systems*, OSDI 2006. [USENIX full text](https://www.usenix.org/legacy/event/osdi06/tech/full_papers/burrows/burrows_html/) | Section 2.4, Locks and sequencers.  |
| R3 | Robert Kallman et al., *H-Store: A High-Performance, Distributed Main Memory Transaction Processing System*, PVLDB 1(2), 2008. [VLDB PDF](https://www.vldb.org/pvldb/vol1/1454211.pdf) | Sections 2–3, engines and single-sited transactions.  |
| R4 | PostgreSQL 18 documentation, *SELECT*. [Official documentation](https://www.postgresql.org/docs/18/sql-select.html#SQL-FOR-UPDATE-SHARE) | The Locking Clause, `SKIP LOCKED`.  |
| R5 | PostgreSQL 18 documentation, *Asynchronous Commit*. [Official documentation](https://www.postgresql.org/docs/18/wal-async-commit.html) | Durability, external-action caution and group commit discussion.  |

PostgreSQL 18 URLs are pinned for reproducibility, not a proposed RustFlow minimum version. No benchmark numbers or performance claims from the papers have been transferred to RustFlow. No additional service, broker, peer protocol or S3 coordination is recommended. The paper citations are evidence for mechanisms and limitations; the proposed PostgreSQL transition design still needs implementation-specific race/failure qualification.
