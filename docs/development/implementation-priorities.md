# Initial-release implementation priorities

RustFlow's approved direction is [revision 3.2](../architecture/r3.2/REVISED-PLAN.md), adopted by the [initial-release scope](../architecture/initial-release.md). This replaces the old LF implementation frontier. M0 scope adoption is completed by the present document/catalog update. No product runtime feature is implemented or qualified by that update.

The next useful product task is **R32-M1-01**. The [task catalog](../../contracts/work-items.json) and [acceptance catalog](../../contracts/acceptance.json) hold its concrete contract and the remaining work. A coordinator's explicitly supplied live ledger determines assignments; this roadmap does not reactivate an old branch or authorize publication.

## First executable task: R32-M1-01

Establish the identities and native atomic-command contract, then implement scoped SQLite admission and completion so two independent local processes can perform useful tasks in one logical run. The essential change is from a Store owner held throughout execution to short authoritative transactions around each task's admission and accepted outcome. User code runs outside those transactions.

Persist distinct deployment incarnation, logical run, immutable execution revision, task invocation, attempt, worker incarnation, task epoch and commit identity. Retries create attempts; a rerun creates a linked revision; neither overwrites a retained successful result. Use durable dispatch intent and commit lookup so a lost acknowledgement does not imply a fresh execution. Define resource and policy hooks at the command boundary so the PostgreSQL implementation and later holds/ordering can use the same semantics.

Useful existing entry points include `flow-store`'s `workspace.rs`, `owner.rs`, `schema.sql`, `runtime_admissions.rs`, `runtime_workers.rs`, `task_completions.rs` and `task_completion_write.rs`; `flow-model`'s admission/worker/workflow records; and the native runtime call path. Existing immutable outcomes, output slots and acceptance validation are reusable foundations. A wrapper around the current workspace lock is insufficient for independent workers.

The first observable result is two processes claiming different tasks of one run. The same-task race admits one winner; an old epoch cannot accept a late completion; a repeated exact commit returns the accepted receipt. Missing discovery hints must not lose durable ready work, and a held or unresolved task must not prevent unrelated work. The shared command specification and bounded conformance fixtures prepare PostgreSQL parity; SQLite observations alone do not establish PostgreSQL isolation or failover behavior.

Inspect the full task before work:

```sh
python3 -B tools/project.py task R32-M1-01 --tests
```

This reports specifications only. The implementation and its focused controls are future work.

## Delivery order

Milestones express dependencies and user-visible results. They do not require a serial rewrite: packaging, interface design, fixtures and static read-model work may progress in parallel when their actual contracts are stable. The task DAG identifies hard integration prerequisites. Each task also has `parallel_start` guidance for useful work that can begin once named interfaces are stable; an assigned bounded contribution may start earlier without claiming the full task exit. Completion still requires the applicable integrated behavior.

| Stage | Deliverable and reason | Exit basis |
| --- | --- | --- |
| M1 | One native command model; SQLite local and PostgreSQL shared coordination; immutable artifacts/results; accepted worker registration and named task-group eligibility | Independent compatible claims, one-winner races, stale result refusal and policy/update arbitration on the actual backends |
| M2 | Ordinary installation/environments, friendly CLI/SDK and mixed task/asset execution with persisted outputs and durable retry/deferral | A new user runs a small DAG without private runtime/candidate admission ceremony; plain task success remains simple |
| M3 | Public recovery, protected admission/holds, resume/selection, remote continuation/cancellation and inactive restore | Safe work proceeds using exact retained inputs; uncertainty remains actionable and explicit resolution cannot silently repeat protected effects |
| M4 | Per-port slices, partitions/mappings, multi-assets, resources/I/O/checks, schema/capture/consumption, evidence predicates, ordering, automation and backfills | Mixed-partition and incremental extract/load journeys, with exact progress/evidence and cross-run policy enforcement |
| M5 | Standard OpenLineage replay, indexed catalog/lineage, workload-shaped history and static snapshots | Late/duplicate input and interrupted exports preserve evidence; meaningful static inspection works with the engine stopped |
| M6 | Optional stable task-domain ownership/draining plus bounded measurements and platform/release support | Shared and owned policies preserve the same task/recovery/durability semantics; measured workloads and limits support actual claims |

Basic task groups and compatibility queries belong in M1/M2. Optional exclusive domain ownership and any HRW placement optimization belong in M6. A task domain owns **new admissions**; individual task claims continue to own completion. Moving a group cannot invalidate a still-current result, authorize a duplicate attempt, reset a retry budget or clear an ordering/recovery hold.

### Scoped tasks

| Task | Outcome | Prerequisites |
| --- | --- | --- |
| R32-M1-01 | Native identities, atomic commands and scoped SQLite task claims | None |
| R32-M1-02 | PostgreSQL shared coordination with matching logical outcomes | R32-M1-01 |
| R32-M1-03 | Durable artifact references, outcome bundles and resource scope | R32-M1-01 |
| R32-M1-04 | Worker registration, named groups and hard task eligibility | R32-M1-01 |
| R32-M2-01 | Ordinary installation and portable execution environments | R32-M1-01, R32-M1-03 |
| R32-M2-02 | Ordinary task/DAG lifecycle, CLI and SDK vertical slice | R32-M1-02, R32-M1-03, R32-M1-04, R32-M2-01 |
| R32-M3-01 | Protected admission, nonexpiring recovery holds and resolution | R32-M1-02, R32-M1-03, R32-M2-02 |
| R32-M3-02 | Resume, arbitrary selection and evidence-based retained inputs | R32-M2-02, R32-M3-01 |
| R32-M3-03 | Remote continuation, cancellation and inactive restore | R32-M2-02, R32-M3-01 |
| R32-M4-01 | Independent port bindings, calendars and partition mappings | R32-M1-03, R32-M2-02 |
| R32-M4-02 | Multi-asset outcomes, resources, I/O and version-bound checks | R32-M1-03, R32-M2-02, R32-M4-01 |
| R32-M4-03 | Schema history, source capture and exact consumer progress | R32-M1-03, R32-M3-01, R32-M4-01 |
| R32-M4-04 | Evidence predicates and ordered admission across runs | R32-M3-01, R32-M3-02, R32-M4-01, R32-M4-03 |
| R32-M4-05 | Sensors, schedules, composable automation and bounded backfills | R32-M2-02, R32-M3-02, R32-M4-01, R32-M4-02, R32-M4-04 |
| R32-M5-01 | Standard OpenLineage storage replay and lightweight transforms | R32-M1-03 |
| R32-M5-02 | Indexed asset/run catalog and attributed transitive lineage | R32-M3-02, R32-M4-02, R32-M4-03, R32-M4-04, R32-M5-01 |
| R32-M5-03 | Durable history export, compaction and retention | R32-M1-02, R32-M1-03, R32-M2-02 |
| R32-M5-04 | Static catalog snapshots and optional live read source | R32-M5-01, R32-M5-02, R32-M5-03 |
| R32-M6-01 | Optional stable task-domain ownership and safe reassignment | R32-M1-04, R32-M3-01, R32-M3-03, R32-M4-04 |
| R32-M6-02 | Integrated journeys, workload measurements and support qualification | All preceding R32 implementation tasks |

The end-to-end M6 task integrates evidence from the preceding deliverables; it is not a new administrative proof hierarchy. All product tasks start `NOT_STARTED`. The current task and acceptance catalogs supersede the LF task statuses as a roadmap without rewriting any historical result.

## Semantics to carry through every stage

Tasks are the sole execution unit. Assets/partitions identify logical data, and ordinary functions can consume or produce none, one or many. A non-subsettable MultiAsset remains one invocation, while task-group members remain independently executable tasks. Authoring conveniences, YAML and maintained tool packages lower to or invoke this same model.

Execution success, explicit completed-empty coverage, accepted materialization, logical data-version change and confirmed consumption are separate facts. A task-success gate cannot invent a required input; an empty current poll cannot erase older backlog. Exact source/landing/target schemas bind to observations and versions, not a mutable latest-schema label.

Trigger cursor, accepted source capture and confirmed target consumption have separate identities and commit boundaries. Consumers select exact accepted unconsumed versions at a recorded cut; a no-op merge can consume them without changing target data. Stable consumer/input admission survives regrouping. SQL text, match influences and optional branch metadata are evidence, not proof of arbitrary MERGE correctness or permission for DDL.

Ordering names its stream/group, versioned dimension, predecessor, initial boundary, evidence and acceptance unit. Pending/held work waits; a definitively unsatisfied condition follows configured wait/skip/fail-before-execution. A concurrency limit or one worker is not a chronological guarantee. Strict per-unit acceptance cannot be satisfied by an unexecuted predecessor inside a batch.

Worker compatibility, hard routes, soft preference and optional owned admission are separate. Group membership is versioned and checked at claim. Hard restrictions never widen through fallback. Impossible configurations differ from temporarily absent eligible workers. Backend registration and outbound connections suffice; peer RPC, a broker and a permanent RustFlow leader are unnecessary.

Native accepted outcomes are fenced and immutable under the declared backend durability. Leases do not stop paused code, and a control transaction does not atomically commit S3 or an unrelated destination. Destination lookup, idempotency, fencing or explicit unresolved holds govern external effects. Manual once-only admission persists independently of the lease and of run/attempt IDs.

## Storage and inspection decisions

Use indexed SQLite/PostgreSQL rows for claims, retries, current state, ordering/holds, progress and current catalog queries. Use immutable local/S3 artifacts in useful native formats. Export scan-oriented history in typed, bounded Parquet batches with small manifests; keep old-run point reads efficient. Parquet is not the coordination database and S3 is not a control backend. Iceberg is outside internal persistence scope, while ordinary tasks can operate on user Iceberg assets.

Export reserves exact outbox membership, writes files, publishes an accepted manifest and acknowledges those same rows. Sequence allocation is not commit order. Compaction retains event identities, batch evidence and pinned roots. Static snapshots combine native state and accepted archive references from one database cut, pin one generation and show freshness and coverage. Imported lineage stays attributed evidence unless an explicit readiness policy gives a trusted source a bounded use.

## Additions, replacements and removals

| Action | Scope |
| --- | --- |
| Add | Core PostgreSQL coordination, local/shared command conformance, task capabilities and groups, public retry/resume/select/reconcile/cancel, durable protected admission/holds and ordered work |
| Add | Independent per-port slices, schema history, exact capture/consumption, standard OpenLineage, indexed transitive catalog, Parquet history publication and coherent static hosting |
| Change | One native authority means one transition model with scoped concurrent claims; actual accepted evidence governs reuse/readiness; ordinary installation replaces private environment admission |
| Change | Worker policy selects executable tasks; domain assignment is an optional optimization and cannot alter admitted task authority or business recovery identity |
| Remove from active scope | Whole-run/workspace ownership as the cluster model, SQLite-only/shared-backend deferral, S3-only coordination, private wire as the interoperability ceiling and loopback-only catalog delivery |
| Remove from active gates | Exact private Python/btrfs candidate ancestry, universal original numeric performance targets, mandatory old LF/Q selections, predecessor-reader release requirements and migration documentation |
| Preserve | Immutable outcomes/history, no false success, scoped fencing, exact version/evidence, secret hygiene, inactive restore/new incarnation and useful existing fault oracles |

The user explicitly does not require backward compatibility or migration documents for this initial release. The preserved review's migration-sequence label is read here as implementation sequencing, and the legacy-format part of its restore journey is superseded. Restoring inactive, preserving references and avoiding reused authority identities remain safety requirements.

## Verification and remaining choices

Use the [118 review cases](../../contracts/work-items-and-acceptance.md) as acceptance specifications and the [142-row concept inventory](../architecture/r3.2/CONCEPT-COVERAGE.csv) as semantic coverage. Relevant existing tests may become fixtures or oracles when they match the new contract; earlier passes and old candidate restrictions are not new-release qualification. No test route is claimed simply by copying a source identifier.

Pin the public SDK/configuration spelling, supported platform/backend versions, OpenLineage schema/facet range, retention periods and workload-derived batching/index limits during the owning implementation tasks. The review deliberately leaves these choices open. Do not turn example command/configuration shapes, PostgreSQL documentation URLs or experimental file sizes into unstated product guarantees.

Measure complete access paths and equal-durability workloads, including short/long tasks, hot routes, heterogeneous capabilities, churn, backend delay, cold/warm reads, late data and recovery. Report useful work, tail latency, backend overhead and costs. Neither H-Store nor HRW supplies evidence of RustFlow throughput. A copy edit or catalog update needs focused document validation; critical storage/ownership changes need actual race/fault tests.
