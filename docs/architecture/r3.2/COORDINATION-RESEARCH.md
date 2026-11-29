# Coordination and storage decision after the workflow review

**29 November 2026 | Revision 3.2 | Design synthesis, no implementation or benchmark**

## Current decision

PostgreSQL supplies shared persistent ACID state and coordination. SQLite supplies same-host local execution and testing without PostgreSQL. Both implement the same logical native commands. S3 stores immutable artifacts, archived history and static exports; it is not a control-state backend.

This supersedes the earlier optional S3-only protocol. The exact prior research remains inside historical-review/INPUT-REVISION-3.zip as decision history, not a delivery requirement. No object-store coordination fallback or separate S3 protocol milestone remains.

## Access patterns

| Workload | Representation |
|---|---|
| Claims, retry times, ordering frontiers, holds and once-only admission | Indexed PostgreSQL/SQLite rows with short guarded transactions |
| Trigger/source/consumer progress and exact input membership | Versioned transactional records and compact accepted manifests |
| Current catalog, schema/transform identities and recent-run lookup | Indexed operational state and rebuildable projections |
| Long-term events, materializations, checks and lineage scans | Batched partitioned Parquet after durable outbox acceptance |
| Large task outputs and logs | Immutable files/objects in their useful native format |
| Archive/static snapshot discovery | Small versioned manifests referring to published objects |

The workload rationale and measurements are in REVISED-PLAN.md section 4. Parquet is not a task queue; Iceberg is not an internal requirement. No format or file size is claimed fastest without measurement.

## SQL authority and ephemeral workers

Claim individual invocations in short transactions. Acquire logical permits and validate ordering/admission prerequisites there. Run arbitrary code outside the transaction. Completion verifies ownership/resource generations and accepts the outcome and native events atomically.

PostgreSQL SKIP LOCKED helps queue selection; it is not a consistent-read solution for every dependency query. SQLite serializes local writes while task work runs outside transactions. WAL is a same-host facility, not a shared network-filesystem database. Sources: SOURCES.md S01-S02.

Notifications and heartbeats are hints; durable work and outboxes remain discoverable after missed wakeups. Nodes need PostgreSQL and shared artifacts, not a peer network or broker. With all workers/timers stopped, state survives but scheduling does not progress.

## Selectable recovery

When policy permits repetition, use attempts, native fencing and destination recovery contracts. Timeout is failure suspicion, not proof that old code stopped. Task epochs cannot order unrelated writers of one target; its shared scope needs its own generation.

For protected scopes, persist once-only admission before possible dispatch and a separate nonexpiring recovery hold when effects are unresolved. Preserve admission across completion, new runs and batch regrouping. Operation-scoped protection permits distinct future loads; once-per-partition admission is stronger.

Supported resolution can reconcile completion, establish non-start, retain the hold, or deliberately authorize another execution. Unlocking does not kill an old process or authorize retry by itself. A deliberate exception after possible execution is recorded honestly. PROTOCOLS.md section 4 specifies the contract.

The papers in SOURCES.md S12-S15 explain lease, fencing and durable deduplication foundations; they do not prove this RustFlow composition. Bounded state-machine and actual backend fault tests remain necessary before implementation claims.

## Ordered incremental consumption

Trigger progress, accepted source capture and confirmed target consumption have separate boundaries. Accept a source checkpoint with exact output references or explicit completed-empty evidence. Confirm consumption only after destination application/deduplication is established.

Select exact pending accepted input versions at a database cut. Do not substitute file listings, maximum timestamps or producer success for consumption. Preserve protected consumer/input admission across regrouping and use explicit reprocessing policy for changed semantics.

Ordering identifies group, predecessor, starting boundary, acceptance unit, success predicate and wait/skip/fail action. Validate admission across runs. Strict per-day acceptance normally separates days; grouped work needs a distinct internal/external predecessor contract. Whole-target serialization and business order solve different problems.

## External boundaries and archives

Upload immutable artifacts before accepting references. A failed native commit may leave an orphan, not a materialization. PostgreSQL ACID alone does not atomically include another warehouse, API or object store. A destination adapter can commit a stable operation receipt together with its merge and look it up after acknowledgement loss; otherwise preserve uncertainty and the required hold. Sources: S03, S15, S26.

Reserve exact committed outbox members under a durable batch ID, publish Parquet files, accept the archive manifest, and acknowledge those members. Sequence allocation is not commit order; a maximum sequence watermark can miss a late-committing earlier allocation. Source: S11.

Compaction retains old roots and batch identities while readers/recovery can reference them. Static exports capture native state and accepted archive references from a defined database snapshot, recording hot/archive coverage and retention pins.

Measure coordination and point lookup separately from scans, object requests, exporter lag and maintenance. Local conformance aids development; it does not substitute for PostgreSQL isolation/failover testing.

## Task policies and optional stable assignment

Worker configuration selects executable tasks or named task groups, with compatibility queries and deterministic group expansion. It introduces no worker asset ownership or asset routing. The claim transaction validates accepted capability, group and policy revisions. Group changes affect new admissions while admitted tasks retain their own lifecycle authority.

Optional task-domain ownership can reduce competing claims and improve locality. An explicit mapping or HRW recommendation is desired placement; PostgreSQL/SQLite grants actual ownership. Domain generations govern new task admissions, and individual task claims govern completion. Normal drain, explicit revocation and unresolved recovery remain distinct. See WORKER-PLACEMENT.md and PROTOCOLS.md section 4.7.

Bounded batching/local caches retain durable per-task admission and acceptance. Compare local SQLite, a single PostgreSQL worker, shared claiming, affinity and owned task domains under equivalent durability; no single-node-equivalence guarantee is made. SOURCES.md S28-S30 provides the mapping, locality and durability references.
