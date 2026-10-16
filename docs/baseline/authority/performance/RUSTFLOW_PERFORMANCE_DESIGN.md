# Rustflow: performance by construction

## A research-backed performance design and requirements supplement

**Revision:** 1.0 · **Decision date:** October 15, 2026, America/Los_Angeles · **Research session:** October 16, 2026 UTC  
**Disposition:** Complete research and design-integration package. Product implementation and hardware qualification are **NOT_RUN**.  
**Scope:** Native startup; authoring; identities; incremental planning; scheduling; durable state; managed artifacts; storage-mediated OpenLineage replay; local and portable ephemeral execution; remote I/O; memory; packaging; operational overhead; and performance qualification.

> **The recommended architecture minimizes repeated work, not merely the duration of individual operations.** Persist the information that makes the next invocation cheap; process only the affected frontier; publish observations in discoverable immutable batches; bound all concurrency by actual resource budgets; and preserve the evidence that makes reuse safe.

This document is self-contained. It defines the needed concepts, explains the algorithms and their limits, proposes implementable requirements, identifies changes to the existing TDD, and specifies experiments that decide whether optional complexity earns its place. The companion CSVs provide machine-readable indexes, not additional hidden requirements. The original TDD is not overwritten.

### Reading map

| Purpose | Read |
|---|---|
| Architectural decision and strongest findings | §§1–4 |
| Mathematical guarantees and unavoidable costs | §5 |
| Implement planner, scheduler and authoring optimizations | §§6–8 |
| Implement storage-mediated observation replay | §§9–10 |
| Implement metadata, artifacts and resource bounds | §§11–13 |
| Packaging, maintenance and portable execution | §§14–15 |
| Decide whether an optimization is worth its overhead | §16 |
| Build the qualification program | §17 |
| Integrate into the existing TDD and work ledger | §§18–20 |
| Verify sources, provenance and scope | §21 and appendices |

## 1. Executive decisions

Rustflow is a workflow coordinator, not a data-processing engine. Python, SQL engines, command-line programs and external job services perform transformations. Rustflow owns the workflow definition, attempt history, execution permissions, verified result references, acceptance decisions and recovery. Its process may terminate between invocations; its logical workflow persists.

The most recent operator decision makes **OpenLineage the public observation format, delivered through producer-owned durable storage**. Rustflow reads completed event objects or sealed batches. It has no mandatory live OpenLineage receiver, HTTP ingestion service, Kafka consumer, or processor callback. Producers retain and manage their own observations; Rustflow does not delete, rewrite, or write acknowledgement markers into that source store. Local directories support fully local runs. Optional object-store adapters support remote observation sources.

The strongest performance changes are these:

1. **Make indexed observation discovery a published optional storage profile, not an undocumented optimization.** Arbitrary late additions to an unindexed directory or object prefix cannot be discovered completely through a permanently advancing filename cursor. Producers need immutable batch manifests and known publication heads for scalable incremental replay. Generic file compatibility remains possible, with explicit scan cost and completeness limits.
2. **Persist the execution frontier and validated planning indexes across process exits.** Do not recreate a Python graph, replay all historical facts, or rescan all tasks whenever a job finishes. Separate invariant definition state, active execution state and newly observed changes.
3. **Give unchanged-environment checks a real trust contract.** A lockfile, timestamp, read-only flag or cached digest does not prove arbitrary mutable installed bytes are unchanged. Fast reuse needs qualified immutable captures or a trusted mutation protocol. Otherwise account for the necessary revalidation cost.
4. **Use one resource budget across parsing, database caches, network reads, hashing, logs and active work.** Separate CPU parallelism from I/O concurrency. Read-ahead is a reservation of bytes, not permission to create unlimited futures.
5. **Keep SQLite transactions narrow and durable.** Batch compatible facts; retain the existing commit-before-permission and content-before-reference boundaries. Do not improve benchmarks by weakening synchronization. Measure last-connection close and checkpoint work in an ephemeral process.
6. **Avoid full-state rewriting at every small change.** A complete candidate map or portable database snapshot can make a sparse workflow update cost proportional to all retained state. Use indexed projections now; require an explicit format decision before introducing canonical persistent-map identities or portable delta checkpoints.
7. **Treat tiny and large workloads differently through the same semantics.** Small pure bookkeeping runs inline without thread-pool setup. Larger independent work uses bounded batches and parallel execution. Fresh Python workers remain the default; task fusion or pooled workers cannot silently change isolation.
8. **Gate advanced optimizations with end-to-end measurements.** SIMD parsing, alternative allocators, compression, Salsa, sophisticated cache admission, custom I/O backends and profile-guided compilation are conditional investments—not automatic requirements merely because a successful upstream project uses them.

The best initial implementation is a compact Rust engine with durable indexes, ordinary streaming I/O, prepared database statements, bounded queues, explicit observation manifests and a portable fallback path. It does **not** require DuckDB, a general incremental-computation framework, a custom storage engine, a distributed consensus service, or a universal transformation language.

### What is proved, and what is not

Section 5 proves conditional bounds for graph work, change propagation, discovery, byte verification, replay convergence, batching, memory admission and checkpoint amplification. Several recommended algorithms meet lower bounds for their stated subproblem. These are mathematical arguments under explicit assumptions, not product measurements or machine-checked formal verification.

There is no evidence here that the whole product is globally fastest. Different hardware and workloads favor different policies; even simple scheduling objectives require difficult combinatorial choices. The engineering goal is **work-efficient, bounded, semantically correct execution with measured Pareto improvements**, not an unqualified maximal-speed claim.

## 2. Research approach, authority and inspected baseline

### 2.1 Approach established before research

The investigation followed seven stages: reconcile the authoritative files and subsequent decisions; identify correctness and lifetime invariants; model whole-system costs; inspect current primary documentation and selected implementation boundaries; derive algorithms and lower bounds; map changes to exact TDD sections/tasks; and define reproducible qualification and overhead-removal tests.

The review deliberately separates four kinds of statement:

| Label | Meaning |
|---|---|
| **Baseline** | A requirement or design present in the supplied project artifacts |
| **Operator direction** | A later explicit decision in this conversation, superseding an earlier proposal where identified |
| **Research observation** | A capability or technique supported by the cited primary source |
| **Proposed requirement / derivation** | This report's recommendation, proof, or experiment; it is not an achieved product property |

No complete uv, ty, DuckDB or Rustflow implementation audit is claimed. The research inspected official technical documents and selected source files, including uv cache publication/identity code and ty's inference-query boundaries. Mutable upstream pages and branch URLs are research observations, not qualified dependency locks.

### 2.2 Source baseline

The inspected baseline comprises `TDD.md` and its companion task, traceability, acceptance, component, limit and schema catalogs; the final TRS registry; the final architecture; and the Rustflow decision addendum. There are **236 stable TRS entries: 228 active obligations, six numeric proposals and two retired duplicates**, plus **78 normative profile clauses** and **52 implementation tasks** in the original TDD package. The numerical proposals subsequently received directional operator approval in the decision addendum; exact benchmark/profile qualification remains separate. Appendix A records source hashes. The complete requirement disposition index retains every original ID, status, normative statement, acceptance criterion and existing mapping.

Important inherited requirements are not optional optimization targets:

| Invariant | Existing authority |
|---|---|
| No required resident or external services for an offline local workflow | LF-LIF-001–004; TDD D01, D09 |
| One mutation owner; fencing messages is not proof that old effects stopped | LF-LIF-006–007; D07–D08 |
| Pure deterministic decisions and explicit observations | LF-RUN-001–002; D05, D09 |
| Fresh supervised Python workers by default | LF-RUN-007–008, 010–013; D08 |
| Reuse binds actual consumed inputs and actual relevant environment | LF-AUT-009; LF-PLN-006–009, 015–016; D05 |
| Duplicated mapped keys rejected before affected expansion dispatch | LF-IDN-003–004; D05.4 |
| Content durable before authoritative reference; checked bytes are published | LF-ART-005; LF-PUB-002–006; D10–D11 |
| Read-only passive inspection, bounded hostile inputs and secret handling | LF-SEC-002–005, 018; D15 |
| Essential evidence remains enabled when optional profiling is disabled | LF-OBS-001, 008; D16 |
| Resource caps, equivalent guarantees and prospective performance evidence | LF-PER-001, 008–015; D17–D19 |

The source TDD uses SHA-256 domain-separated identities and canonical JSON rules in D03. It specifies an uncompressed LFAR/1 archive in D14. These are not silently replaced by BLAKE3, an in-memory serialization format, a compressed archive, or a different semantic hash.

### 2.3 Later decisions requiring explicit integration

The original TDD is local-only and does not completely specify independently managed external jobs or portable same-workflow checkpoints. The older OpenLineage addendum proposes live ingestion; the later operator decision removes it. This report follows the **later storage-replay-only direction**, not that obsolete live-receiver proposal.

The specific amendments required are listed in §18. Nothing in this report treats an OpenLineage `COMPLETE` observation as proof of accepted results, turns a backup restore into automatic execution permission, or allows a local child process to escape supervision for speed.

### 2.4 Current DuckDB interpretation

The research found an official **DuckDB 2.0 preview**, including asynchronous remote reads and reworked recursive execution. The inspected materials distinguish 1.5-era stable behavior from 2.0 preview work. “DuckDB 2” is therefore treated here as that documented preview line—not an invented separate library, and not a qualified stable dependency for Rustflow. [S11–S13]

No DuckDB benchmark ratio is adopted as a Rustflow target. Relational scan workloads, processor lifetimes and memory budgets differ substantially from an ephemeral orchestration coordinator.

## 3. Performance objectives and supported regimes

### 3.1 Approved-direction budgets

The decision addendum adopts these release budgets and nonblocking stretch goals. They apply to their **defined reference fixtures**, not every possible machine or configuration.

| Metric | Release budget | Stretch goal | Boundary |
|---|---:|---:|---|
| Warm native help/version p95, fresh process | 50 ms | 25 ms | No project import, database open or network |
| Unchanged stored 10,000-node / 20,000-edge plan p95 | 250 ms | 100 ms | Stored definition/indexes; no new external-byte hashing |
| Coordinator peak RSS, 100-node fixture | 50 MiB | 32 MiB | Workers/browser also reported separately and in total |
| Additional coordinator RSS: 1 MiB vs 5 GiB artifact | 16 MiB | 8 MiB | Real integrity and durability retained |
| Coordinator peak RSS: one million mapped units | 512 MiB | 256 MiB | Complete bookkeeping lifecycle; simulated workers labeled |
| Compressed native executable plus thin SDK | 40 MiB | 25 MiB | Original named distribution profile; per-platform results retained |
| Distribution including UI assets | 80 MiB | 50 MiB | No runtime Node dependency |

The additional 3× reuse benchmark is meaningful only with a prespecified workload and sufficient **reusable execution cost**, not merely 80% of task names. Section 5.13 derives its overhead allowance.

The inherited warm proposal is 20 warmups and 200 separately launched measured processes; the empirical nearest-rank p95 is sample 190 after sorting. This is not, by itself, a high-confidence population p95 bound. Keep exploratory pilot work separate from the approval and confirmation stages required by PERF-1.

### 3.2 Optimize a vector, not a single number

For each workload/profile report:

```text
Cost = (wall latency, CPU time, peak coordinator RSS, peak total-process memory,
        memory-time, local read/write bytes, remote bytes, remote requests,
        durable barriers, retained storage, startup/cleanup cost,
        implementation and qualification burden)
```

Reliability, semantic conformance, privacy and resource ceilings are constraints. They are not exchangeable for a better weighted performance score. Monetary weighting is optional and uses actual current provider rates only when cost claims are made; request and byte counts remain useful without price assumptions.

The product needs at least four regimes: tiny offline one-shot commands; repeated local development; large but bounded mapping/history; and high-latency remote observation replay. Portable short-lived execution adds a fifth regime. One unconditional “fast mode” is unlikely to be best for all five.

## 4. Lessons from high-performance projects

### 4.1 uv: avoid preparation and materialization you do not need

**Research observation.** uv's cache policy varies with the input: HTTP cache information, exact Git commits and documented local-file heuristics. It warns that broad glob-based invalidation can require expensive filesystem traversal. Its CI guidance also notes that restoring cached prebuilt wheels can cost more than downloading them again. [S01]

**Rustflow derivation.** Reuse prepared environments and exact captured definitions; never run a resolver at every task launch. Cache admission must account for retrieval and verification, not just hit rate. Do not copy uv's local timestamp heuristics into Rustflow's stronger actual-byte identity contract. An environment preparation cache and a trusted computation-input identity are different objects.

**Research observation.** uv's resolver prioritizes candidates deterministically, prefers existing decisions and prefetches needed metadata; its documentation identifies metadata loading as an important cost. Its selected cache implementation publishes staged directories and separates logical identifiers from physical cache locations. [S02–S04]

**Rustflow derivation.** Persist reusable decisions, deduplicate metadata fetches within an invocation, publish complete objects before references, and avoid strings/path reconstruction in hot loops. Do not add PubGrub to ordinary DAG scheduling: dependency-version resolution and runtime readiness are different problems.

**Research observation.** uv exposes distinct concurrency controls for builds, downloads and installs. Its internal Rust interfaces are not a stable public integration contract. [S05–S06]

**Rustflow derivation.** Integrate the supported uv command interface in the explicit preparation adapter. Separate CPU work, local I/O and remote request limits, but coordinate their memory budgets. Do not copy upstream numerical concurrency defaults onto different hardware.

### 4.2 ty and Salsa: choose dependency boundaries carefully

**Research observation.** ty emphasizes fine-grained incrementality. The inspected inference implementation separates several queries and explicitly avoids unnecessary cross-file query dependencies and duplicate cached information. Those internal interfaces are unstable. [S07–S08, S10]

**Research observation.** Salsa tracks dependency changes, reuses unchanged query results and can stop propagation when recomputation produces an equal result. Its “durability” classes describe expected input-change frequency, not disk durability. [S09]

**Rustflow derivation.** Store separate identities for task computation, each output, checks and accepted revisions. A change to diagnostic metadata must not invalidate a consumer of an unchanged dataset. Separate environment preparation, graph compilation, plan selection and result checks so an unrelated change does not invalidate an oversized aggregate query.

A long-lived language server benefits from retained memory. Rustflow must additionally persist its useful indexes across process death. Adding Salsa alone does not create portable memoization or eliminate environment verification. Keep the TDD's simple indexed planner until measurements identify a specific computation for which a framework reduces total cost.

### 4.3 DuckDB: batch, prune, manage memory, and retain the right state

**Research observation.** DuckDB uses vectorized execution, with multiple vector representations rather than one heap object per scalar. Its memory architecture combines streaming execution, buffer management and spill for supported operators. [S14–S15]

**Rustflow derivation.** Use compact descriptors, typed columns and bounded batches for graph and observation processing. Keep cold JSON payloads separate from scheduler fields. Spill complete mapping validation when needed. Do not import a database engine merely to batch a few hundred metadata records, and do not copy a vector-size constant independent of event size.

**Research observation.** The 2.0 I/O preview separates regular processing from asynchronous fetch work, uses read-ahead, and governs prefetched memory. The implementation described in the article uses separate pools, including threads for blocking I/O; it is not a blanket claim that all paths use kernel-native asynchronous I/O. [S12]

**Rustflow derivation.** Hide remote latency with bounded outstanding requests and reusable connections while keeping parsing/hashing capacity independent. Reduce prefetch when decoding or storage commits become the bottleneck. Warm local metadata may be faster without any asynchronous scheduling machinery.

**Research observation.** The recursive-execution preview retains invariant scheduling/build state, works from frontiers, and selects execution strategies according to actual work shape. It preserves repeatability boundaries instead of reusing volatile operations indiscriminately. [S13]

**Rustflow derivation.** The important analogy is lifetime: a workflow definition outlives one reconciliation round. Keep compiled dependency indexes and visit newly affected units, not the entire retained graph after every observation. Run a tiny reducer batch directly; parallelize only sufficient independent pure work. Do not fuse task execution or omit durable transitions.

**Research observation.** DuckDB 1.3 introduced external-file caching. [S16] **Derivation:** distinguish persistent Rustflow cache state from a cache belonging to a processor instance that disappears on exit. Measure restore/population cost before assuming a cache helps a short-lived invocation.

### 4.4 What not to transfer

A SQL optimizer, general recursive-query evaluator, universal type-inference engine, compression zoo, all-platform native I/O layer and elaborate cache replacement algorithm would substantially increase Rustflow's maintenance burden. Their existence upstream is not evidence that Rustflow needs them. Borrow the invariants and cost discipline; reuse small qualified libraries where valuable; retain a simple fallback.

## 5. Mathematical cost model and conditional proofs

### 5.1 Notation and assumptions

Let `V,E` be nodes and edges in a validated definition; `A,E_A` the nodes and edges actually affected by a change; `R` the ready frontier; `H` retained historical facts; `P` active producer heads; `U` newly discoverable observation segments; `N` objects in an unindexed source; `B` bytes that must be read or verified; `F` facet entries touched; `K` result-map entries; and `d` resource dimensions.

Use `p` for effective CPU parallelism, `W` for usable transfer bandwidth in bytes/second, `L` for request latency, `s` for bytes per transfer, `c` for concurrent transfers, and `m` for peak reserved bytes per transfer. Bounds count actual work, not just the number of API calls. Hash-map bounds stated as expected require suitable hashing and bounded keys; adversarial inputs need hard caps or deterministic alternatives. Digest-based identity assumes the selected cryptographic collision resistance; it is not mathematical equality of arbitrary byte strings without that assumption.

### 5.2 P01 — first graph validation has a linear lower bound

**Claim.** On an explicit unsorted graph, complete structural validation must inspect `Ω(V+E)` representation items in the worst case. Adjacency construction plus ordinary cycle/readiness analysis can take `O(V+E)` once identities and edges are normalized.

**Proof.** An unread node or edge can contain the only invalid reference or cycle-forming edge. Two inputs identical on all inspected items can therefore require different answers. Complete validation must inspect all items in the worst case. An adjacency traversal visits each node and edge a bounded number of times, attaining the bound for that phase.

**Qualification.** Canonical sorting, Unicode normalization, schema checks, key comparison and byte parsing add their own work. A comparison-based sort may cost `O(V log V + E log E)` comparisons, with string-length costs as applicable. Calling the complete authoring pipeline linear would be inaccurate.

### 5.3 P02 — incremental propagation can be output-sensitive

**Assumptions.** The definition is already validated; reverse dependencies and per-parent contributions are indexed; changes are known; each unit is processed at most once per stable reconciliation round; effects are excluded from pure reuse.

**Claim.** Dependency propagation in that round can cost `O(A + E_A)`, plus index/ready-queue operations, instead of `O(V+E)` after every completion. With an ordered ready structure, a representative bound is `O(A + E_A + q log(1+R))`, where `q` is the number of queue changes.

**Proof.** Place newly changed units in a deduplicated work set. Processing a changed unit examines its outgoing affected edges once. An unchanged finalized output contributes no new downstream change. Summing visits gives the bound. A graph whose affected outputs all change requires examining those dependencies, making this work order-optimal within the explicit-edge propagation model.

**Limits.** Multiple input changes across different rounds can revisit a unit. Retries, barriers and different outputs are separate changes. General resource feasibility adds cost (§8), and a command that prints every node necessarily emits `Ω(V)` output. No-op fast paths must not falsely claim a full printed plan was produced in constant work.

### 5.4 P03 — unchanged output identities safely stop propagation

Let an eligible deterministic consumer be `y = f(code, environment, configuration, x1,…,xn)` with a complete relevant input contract. If these identities and the required availability/check policies match, and each consumed `xi` retains its identity, the consumer's computation is unchanged under that contract.

**Proof.** Substitute equal arguments into the same deterministic function. Its result is equal. Induction over the downstream DAG applies the same argument to each eligible consumer. A changed producer implementation is irrelevant to that consumer once the producer has actually established the same consumed output value.

**Limits.** This is conditional on determinism, identity soundness and actual consumed versions. It does not cover hidden clocks, random state, opaque UDF effects, mutable aliases or untracked dependencies. A sampled comparison, OpenLineage schema, row count or table name cannot substitute for the necessary equality evidence.

### 5.5 P04 — complete discovery of arbitrary late additions needs an index or a scan

**Model.** The reader has only paginated listing and exact-key reads; new immutable objects may appear under any key. There is no trusted change journal, producer head, final manifest or bound on lateness.

**Claim.** In the worst case, establishing that no relevant unseen object exists requires `Ω(N)` listed entries over the eligible namespace. A cursor that permanently skips old lexicographic keys is incomplete.

**Proof.** Suppose the reader excludes a region of keyspace. A producer may add the only relevant event there. A world with that event and a world without it are indistinguishable to the reader. Therefore the reader cannot correctly assert absence in both. A complete search must cover the eligible keyspace; pagination changes request granularity, not the lower bound.

**Consequence.** Strong per-operation storage consistency does not supply a durable application change index. A bounded overlap window is complete only when the source supplies a corresponding lateness bound. Otherwise report a partially scanned cut, not “no new events.”

### 5.6 P05 — publication-index discovery is proportional to active sources and changes

**Assumptions.** Producer identities/heads are already registered. Each producer appends bounded immutable segments to a versioned manifest chain, publishes its head only after referenced content is durable, and provides a retained path from the reader's last receipt. A final seal closes a generation; later amendments use a newly discoverable registered generation.

**Claim.** A resume can discover changes in `O(P+U)` metadata items, plus `O(B_new)` ingestion bytes and indexing costs. It does not need work proportional to completed historical source objects.

**Proof.** Read each active producer head once. Equal head identities require no historical traversal. For changed heads, follow only unreceipted manifest links until the retained cursor. Each new link is visited once. Read and validate its referenced bytes once. Closed generations need no polling under the sealing contract. Summing yields the bound.

**Limits.** Registration and catalog discovery have their own cost. A missing link or contradictory head blocks completeness. A producer that permits unannounced amendments to closed generations invalidates the fast profile. A linked chain alone also needs bounded replay/compaction and gap detection; it does not make a billion-event first import cheap.

### 5.7 P06 — verifying unknown mutable bytes requires reading them

**Claim.** Without a trusted immutable snapshot, authenticated version binding or equivalent prior guarantee, an exact verifier of `B` arbitrary mutable bytes must inspect `Ω(B)` bytes in the worst case.

**Proof.** If some byte is not inspected, construct a second object differing only there. The verifier sees the same observations yet the objects differ. A timestamp or name does not remove this indistinguishability if it can remain unchanged or be forged.

Streaming a digest with bounded buffers is work-efficient for full verification, but digest collision resistance is an explicit assumption. Hash-while-write removes a later full read only when the verifier knows those were the final bytes and no writer can alter them afterward. This is why sealed environment capture and writer-quiescence contracts are performance features, not bureaucratic additions.

### 5.8 P07 — event replay can converge independently of delivery order

Represent retained observations as an immutable set `S` keyed by qualified event identity, with conflicting payloads retained as conflict evidence. Define merge as set union. Define the visible projection `Π(S)` deterministically using producer ordering where available, qualified facet semantics and explicit uncertainty otherwise.

Union is associative, commutative and idempotent. Thus every permutation and duplication of the same valid evidence set produces the same `S`, and consequently the same `Π(S)`.

This proves **convergence of the proposed model**, not that arbitrary OpenLineage timestamps reveal the true total order. Replacement facets require an ordered latest applicable value or an uncertainty set; they are not a recursive JSON union. A late START cannot erase a terminal observation. Conflicting terminal observations remain conflicts. Producer sequence is scoped to that producer/generation, not a universal order across producers.

Persistent keyed indexes can update touched facets in `O(F log(1+H))` using ordered storage, plus new-event bytes. Re-sorting all history for every event instead costs up to quadratic cumulative work. For unbounded conflicts, historical storage grows; RAM remains bounded by paging and admission, not by pretending conflicts do not exist.

### 5.9 P08 — batching amortizes fixed request and commit costs

Suppose a batch of `k` records pays fixed setup/barrier cost `a` and per-record cost `b`. Its per-record service cost is `a/k + b`. This follows by dividing `a+kb` by `k`.

Waiting to fill batches adds latency. Under a simple uniform-arrival model with rate `λ`, average fill wait is approximately `(k−1)/(2λ)`; bursty arrivals need measurement rather than that approximation. Therefore cap **bytes, count and wait time**, and flush at a required barrier or impending exit.

At most independent compatible decisions may share a durable commit. A dependency chain with `h` causally necessary durability barriers cannot eliminate those barriers through batching. Reducing their count by permitting work before the predecessor commits changes the guarantee, not just performance.

### 5.10 P09 — request concurrency must be sized to bandwidth, latency and memory

In a simplified equal-transfer model, one request occupies a slot for `L+s/W`. With `c` slots, achieved bandwidth is bounded by:

```text
throughput ≤ min(W, c·s / (L+s/W))
c needed to approach W ≈ ceil(1 + W·L/s)
```

The first term is the physical bandwidth limit; the second is bytes completed per occupied-slot time. This is a sizing model, not a guarantee about server sharing, TLS, throttling or heterogeneous object sizes.

Example with deliberately hypothetical values: `W=100 MiB/s`, `L=50 ms`, and `s=1 MiB` suggests about six outstanding transfers. With 4 KiB objects the same calculation suggests roughly 1,281 slots. The latter is a strong reason to batch tiny records, not a recommendation to open that many connections.

The admissible concurrency is also bounded by `floor(M_IO/m)`, available descriptors, provider quotas and the remaining invocation budget. If those caps are lower, accept lower throughput or increase transfer granularity. Do not borrow memory from safety headroom to satisfy the formula.

### 5.11 P10 — bounded allocation follows from reservation invariants

Partition the coordinator's allocation budget into base/allocator headroom, hot graph, database, I/O, parse/projection, logs and active descriptors. Every allocation owner reserves its worst-case live charge before admitting work; release occurs only after buffers/tasks really stop holding memory.

If each component's live charge is at most its reservation and the sum of reservations is at most `M`, induction over allocation/admission/release transitions establishes accounted live memory at most `M`.

This does **not** prove RSS at most `M`: allocator retention, thread stacks, mapped pages, library allocations, kernel accounting and borrowed native memory require additional measured headroom or physical containment. The requirement is both accounting correctness and real-process qualification. A semaphore counting requests without charging response bytes does not meet the assumptions.

### 5.12 P11 — cache and parallelism need a break-even inequality

Let cache creation cost `C`, each later valid hit save `S`, and each hit cost `v` in lookup/validation. Over `n` hits, caching improves the selected cost only if `n(S−v)>C`, before adding eviction, storage and maintenance costs. If `S≤v`, it never wins for that metric.

Similarly, let serial pure work cost `C_work`, effective parallelism be `p`, and scheduling/combine overhead be `σ(p)`. Parallelization wins only if `C_work(1−1/p)>σ(p)`. A tiny frontier should remain serial when this fails. These decisions concern pure internal work; they do not waive task-level process isolation.

Two workloads prove why no unconditional policy is universally fastest: a cache populated but never reused pays `C` with no saving; a heavily reused expensive result can repay it many times. Select by declared regime and measured break-even, not by always enabling a cache.

### 5.13 P12 — the reuse benchmark is bounded by avoided cost

Let full task execution cost be `C`; fraction `r` of that **cost** is safely avoided; and incremental-mode overhead be `O`, including verification, planning, evidence and cleanup. Against a full-computation baseline of `C`, speedup is:

```text
speedup = C / ((1−r)C + O)
```

For `r=0.8`, a 3× target requires `O≤(1/3−0.2)C = 2C/15`, about 13.33% of `C`. Eighty cheap tasks out of one hundred do not imply `r=0.8`. If the baseline also includes orchestration overhead `O_full`, use `(C+O_full)/((1−r)C+O)` and measure both terms. Preserve identical output, durability and isolation obligations.

### 5.14 P13 — full checkpoint upload per wake can be quadratically cumulative

If each of `n` invocations appends `δ` bytes and uploads the entire accumulated checkpoint, cumulative upload is `δ·n(n+1)/2 = Θ(δn²)`, ignoring the initial state. Uploading each delta once is `Θ(δn)` before snapshots and compaction.

This is not a recommendation to build a distributed database casually. It identifies when a simple whole-snapshot portable profile stops being economical. Bounded deltas plus periodic snapshots need their own ownership, read-cut, replay and fencing protocol; a shared transactional backend may then be simpler.

### 5.15 P14 — full result-map identity is not a constant-time update

If the canonical identity hashes the full serialized map of `K` outputs, producing that exact digest ordinarily requires reading those serialized bytes. This is a worst-case arbitrary-edit cost statement, not a cryptographic impossibility theorem: restricted append-only encodings or retained hash-prefix state can reduce work for some edit patterns. They do not provide a general constant-time update for arbitrary edits to the current sorted canonical map. A persistent tree can avoid copying unchanged nodes, but it cannot silently turn the existing whole-map SHA-256 identity into an incrementally updated root identity.

A separately versioned canonical trie can update `k` changed keys by rewriting their paths rather than all values. Its shape must be determined by canonical keys, not insertion history. Fixed-width hashed-key tries have a fixed depth bound; compressed expected depths require their own distribution assumptions. A conventional persistent balanced tree gives `O(k log K)` path copying, but its physical root hash is not necessarily canonical across construction orders.

Therefore first use persistent/indexed representations as derived accelerators while preserving required canonical output. Introduce a new root-identity format only if measured full-map cost justifies the compatibility and migration work.

### 5.16 P15 — globally optimal scheduling is not an inexpensive default

Even ignoring dependencies and all resources except two equal processors, determining whether jobs of positive integer durations can finish by half their total duration requires finding an equal partition of those durations. A general exact makespan scheduler solves that partition instance. Adding dependencies, uncertain durations and multiple resource dimensions does not simplify it.

Rustflow should implement and test its existing deterministic fairness policy, not spend large computation searching for globally optimal schedules. The practical proof obligation is legal admission, bounded work and preserved semantics; throughput improvements are measured against the policy's actual opportunity cost.

### 5.17 Whole-invocation lower bound

For a fixed workload with CPU work `C_CPU`, sequential critical span `S`, required transfer bytes `B`, effective parallelism `p`, bandwidth `W`, unavoidable sequential request rounds `q` of latency `L`, and `h` sequential durability barriers of minimum modeled duration `f`:

```text
T ≥ max(C_CPU/p, S, B/W, q·L, h·f)
```

Use the maximum because independent resources may overlap. Do not add overlapping lower bounds, and do not treat variable disk/network latencies as fixed physical constants. The model tells the profiler where a proposed optimization cannot help: faster JSON parsing does not remove a serial remote listing round; more threads do not remove a durable dependency barrier.

## 6. Fast startup, resumption and incremental planning

**TDD integration:** D01, D03–D06, D09, D13, D16. **Existing work:** LF-T003–004, 009–018, 021, 028–031.

### 6.1 Split command startup into capability stages

The native entry point first parses enough arguments to identify the operation. Help/version completes without opening a workspace, constructing an asynchronous runtime, initializing cloud credentials, discovering Python, loading UI assets or running maintenance. Native inspect loads only the selected metadata reader. Local run enables the local runtime; remote observation replay initializes its storage client only when selected.

Do not let global constructors, logging setup, schema registries, plugin discovery, locale scans or a dependency's default credential chain defeat this separation. Record a syscall/process/network trace for the startup fixture, not just wall time. Cold executable pages and dynamic-library loads belong in the cold-start result.

Keep schema/codecs registered statically or from explicit local configuration. No installed-plugin sweep on every invocation. A broken optional remote adapter must not prevent a local help or offline run command from starting.

### 6.2 Persist a small resume summary with its authoritative facts

Maintain indexed projections for active attempts, pending effect reconciliation, ready candidates, earliest timers, dirty dependency keys, observation-source receipts and unfinished local cleanup. Commit projection changes with the native facts they summarize, or retain a durable projection watermark and replay only the missing suffix before using that projection.

A restart reads the workspace identity and selected profile, establishes ownership when mutation is needed, reconciles unresolved executor authority, then loads only relevant active work. It must not load every historical attempt or reconstruct the original Python object graph.

A no-op **inspection** can be read-only. A mutating resume may legitimately incur owner-generation and durable reconciliation writes even when it launches nothing. Do not erase those writes merely to meet an arbitrary microbenchmark. Report both paths separately.

`next_check_at` is an optimization hint for timers and remote polling, not proof that a source cannot change earlier. An explicit user refresh can request a fresh observation. A scheduled no-op resume may skip not-yet-due optional checks, but must expose its observation cut and cannot claim latest external reality without querying it.

### 6.3 Represent invariant graph state compactly

Normalize external task paths and mapped keys once; retain their strings for diagnostics but use dense typed IDs in hot adjacency arrays. Store forward/reverse edges in contiguous slices or compact adjacency blocks. Maintain direct-parent outcome counts and separate data-readiness/barrier contributions. Do not repeatedly allocate sets of all ancestors or copy a full node record into every queue entry.

Read-only compiled representations are keyed by definition identity plus compiler/schema version. Validate their header, lengths, offsets and source binding before use. A corrupt derived cache is rebuilt or reported unavailable, never allowed to redefine the source. Memory mapping is an optional local implementation, not permission to interpret hostile structures by unchecked pointer casts.

Canonical ordering is applied once when needed for identity. A convenient randomized hash-map iteration order is not the canonical order. For small graphs a simple vector/ordinary map may outperform a more elaborate compressed format; the implementation can use a small representation and a paged large representation with the same semantics.

### 6.4 Persist only useful incremental information

Keep reverse dependencies for changed inputs, code captures, environment captures, output IDs and check identities. A change creates a dirty frontier. Recompute the selected closure, stop propagation at an unchanged consumed output, and persist the resulting decisions. Unknown dependencies invalidate conservatively rather than being omitted for speed.

Avoid automatically caching every tiny pure helper call. The cache key, serialization, index write and reload can cost more than recomputing a few integer predicates. Candidate persistent memoization units are **compiled definitions, normalized blueprints, input/environment captures, per-output reuse indexes and partition dependency indexes**, not every function in the reducer.

The retained planner index must distinguish dependency kinds. A check-definition change usually invalidates the check and publication eligibility, not the producer. An accepted-head event change invalidates saved-plan applicability even when accepted bytes return to an earlier value. Availability changes can block reuse without changing the computation fingerprint.

### 6.5 Partition and repair work

Store time-window endpoints as their resolved UTC values with pinned calendar identity. Index dependency intervals rather than checking every historical partition for every correction. An interval-tree or equivalent ordered index can find overlaps in `O(log n + k)` for an appropriate static/indexed interval representation, where `k` is the reported overlap count. Include index maintenance and explicit expansion of required predecessor closure.

Dense rolling windows can still affect many outputs. A stateful predecessor chain can invalidate the remainder of the requested range. Report that unavoidable work; do not promise sparse repair for a genuinely dense dependency structure. Preserve half-open boundaries, daylight-saving semantics, effective-date splits and source-completeness distinctions.

### 6.6 Prevent hidden full-history work

Every high-frequency query gets an explicit cost expectation: key lookup, bounded range, affected-edge walk or deliberate full scan. A test grows unrelated history by orders of magnitude while holding active work constant. Counters for rows visited, bytes decoded and edges traversed must remain tied to active work except for documented index-depth/cache effects.

Watch particularly for `COUNT(*)` over full histories, repeated latest-per-entity grouping, `OFFSET` pagination, full JSON deserialization to obtain one field, all-root GC during every run, and rebuilding a ready queue from every task on each wake. A wall-time benchmark alone can conceal these defects while the dataset is small.

## 7. Authoring, identity and environment efficiency

**TDD integration:** D03–D05, D10, D15. **Existing work:** LF-T003, 007–017, 049.

### 7.1 Compile once per qualified construction identity

Python graph construction and trusted blueprint builders run once for a qualified combination of source, relevant environment and declared construction inputs. Persist the normalized definition and source maps. Reuse it across invocations only when that construction identity remains valid. Arbitrary Python construction that reads undeclared state remains noncacheable.

YAML stays a native frontend. Parse into a bounded typed representation; preserve source locations separately. Avoid a full generic JSON tree followed by another equally large normalized tree when a typed parse suffices. Cache compiled structural schemas by qualified schema identity, and reject unsupported keywords rather than silently omitting validation.

Potential SIMD parsing is conditional. Most speed comes first from parsing fewer bytes and allocating fewer objects. A replacement parser must preserve duplicate-key rejection, number rules, Unicode treatment, depth/byte caps, diagnostics and unknown-facet retention across the compatibility corpus.

### 7.2 Distinguish prepared environments from immutable execution captures

Support two explicit identity paths:

**Mutable prepared environment.** Use the selected interpreter without hidden installation, but perform the required content/scope verification. Reuse the verification within a proven nonmutation interval; otherwise pay the recheck or declare the relevant computation noncacheable. A lockfile alone does not authorize skipping verification.

**Qualified sealed capture.** An explicit preparation operation creates a content-identified environment/source snapshot under a tested mutation-exclusion mechanism. Later invocations verify its identity/availability and contract instead of rediscovering every package's bytes. Capture mutation, dependency replacement, interpreter changes and relevant native libraries invalidate it. User-writable permissions alone are not an adversarial immutability proof; state the trusted-operator boundary.

The receipt includes capture identity, compiler/interpreter identity, source closure, relevant platform/native dependencies, preparation policy and qualification version. It is not a list of package names. External shared libraries and dynamically selected imports that are not captured or bound remain part of the uncertainty boundary.

Prepare an environment once per distinct identity, not once per task. Lock preparation separately so duplicate requests join the same operation. Failed preparation leaves no valid sealed receipt. The offline prepared path remains usable without uv. No uv internal crate dependency is introduced.

### 7.3 Preserve exact identity semantics while optimizing implementation

Keep canonical public identities unchanged. Accelerate SHA-256 through a qualified implementation and runtime-supported instruction paths rather than silently changing algorithms. RustCrypto documents optimized backends; the linked version, feature selection and portable fallback still require qualification. [S38]

Stream canonical encodings into a digest where possible instead of assembling another complete byte buffer. Retain canonical bytes only when required by the record/format contract, with bounded spill for large manifests. Avoid normalizing the same identifier on every comparison. Intern repeated schema/task strings by immutable identity within a bounded cache.

Do not substitute a fast noncryptographic hash for persistent content identity. An internal map over already validated dense IDs may use a simpler representation; attacker-controlled strings need collision-resilient hashing, bounded operations or a deterministic structure. The standard HashMap documentation describes randomized hashing and its security purpose. [S39]

### 7.4 Do not import unsafe linking shortcuts

A package installer's hardlink optimization does not imply that pipeline outputs may share mutable inodes. D10 currently rejects hard-linked managed outputs and requires actual-handle containment. Preserve that rule. Copy-on-write cloning or filesystem snapshots are optional qualified paths only when later writes cannot alter the accepted object and the final installation/durability protocol still holds.

Cross-filesystem copies cannot be assumed to be renames. Filesystem caches may make repeated reads cheap, but cache warmth is measured and disclosed. A data-integrity benchmark must not call a metadata-only stat check a full verification.

## 8. Scheduler and worker performance without semantic shortcuts

**TDD integration:** D08–D09, D12–D13. **Existing work:** LF-T006, 008, 017–023, 028–030, 050.

### 8.1 Incremental readiness with exact policy equivalence

On each authoritative parent-state transition, update the affected consumers' counts and data/barrier contributions. Evaluate the six supported trigger predicates from those counts. Preserve the source precedence: invalidity, cancellation/deadline, uncertainty/capability barriers, data readiness, trigger eligibility, resource admission, dispatch.

A parent can transition through multiple attempts or segments; charge work per actual contribution change, not once per logical task forever. Coalescing storage writes must not erase observable native transition order. OpenLineage's out-of-order projection is separate from the sequenced native execution reducer.

Use the existing deterministic queue key `(ready_sequence, canonical_task_path, canonical_mapped_key)`. A heap or ordered index avoids sorting the complete frontier repeatedly. Check zero-child, empty-map, one-success-early, skipped joins and uncertainty propagation against an independent simple oracle.

### 8.2 Resource feasibility is a separate cost center

The existing policy chooses the oldest feasible task and prevents starvation for scarce resources while permitting younger disjoint work. A heap by age alone does not make multidimensional feasibility constant-time. With `R` candidates and `d` resource dimensions, a scan can cost `O(Rd)` per resource change.

Start with a bounded ordered scan and instrument rejected-reservation work. If that becomes material, index waiters by the resources whose changes can alter their feasibility. Maintain the original total order when selecting eligible candidates; a blocked task can require more than one resource. Highly overlapping resource vectors retain worst-case broad work. Do not claim an output-sensitive guarantee that excludes feasibility checks.

Fairness has a throughput cost in some workloads. Changing it to shortest-job-first, randomized selection or aggressive backfilling is a scheduling-policy amendment, not a transparent speed patch. Reject impossible reservations before they enter a permanent wait queue.

### 8.3 Avoid premature parallelization of the control plane

The single owner executes cheap state transitions directly. Parallel workers may parse independent immutable records, hash independent files or evaluate independent pure graph portions, returning bounded proposals. The owner validates and commits decisions in the required order.

Do not send one tiny predicate through a thread pool or channel merely because the machine has many cores. Use measured batch crossover points. CPU-intensive parsing/hashing must not exhaust asynchronous I/O threads. Tokio's blocking-task documentation specifically cautions about CPU-bound concurrency and cancellation of already running blocking work. [S34]

No general lock-free scheduler is required initially. A single owner with batched proposals often removes the need for shared mutable structures. Introduce atomics, work stealing or sharded locks only for measured contention with an auditable ownership proof.

### 8.4 Mapping: validate globally, execute with a bounded frontier

Stable mapping needs a complete validated key/input manifest before dispatching that expansion. An adversarial duplicate can occur at the last entry. Stream entries into a quota-controlled spool, canonicalize keys, detect duplicates through a bounded-memory external sort or persistent unique index, then seal the manifest. No children start until the required uniqueness and cardinality checks finish.

Thereafter page eligible mapped descriptors into the live frontier. A million tasks need not mean a million Python objects or live futures. Persist all outcomes and exact counts. Initial validation remains `Ω(N)` and can require `O(N log N)` comparisons/index work; do not promise instant first dispatch for an unknown million-item expansion.

Adaptive representation may keep small maps in memory and switch to spill before budget exhaustion. The switch does not change key identity, ordering, duplicate rejection or resumability.

### 8.5 Worker startup and environment costs

Launch the actual prepared interpreter directly through the supervised worker adapter; do not insert a package-manager command before every task. Keep bootstrap/import code small and separate from SDK authoring conveniences. Optional bytecode preparation is charged to environment preparation and tested on read-only/offline environments.

Fresh process isolation remains the normal path. Pooled workers are a distinct qualified feature with contamination, credentials, memory growth, crash and cancellation tests. Task fusion changes observable retry/checkpoint boundaries and is not in this performance baseline. For microtasks, encourage users to define an intentional larger task where that matches their semantics; do not rewrite task boundaries invisibly.

### 8.6 External jobs and yielding

Before yielding, persist submission intent, stable operation key, executor-owned job identity or explicit uncertain submission state, result expectations, reconciliation policy and next-check information. Release local resources only after confirming no supervised local work is being abandoned. Remote resource reservations remain represented for as long as their policy requires.

On wake, reconcile active independent jobs in bounded batches and deduplicate repeated wakeups through ownership/intent rules. Native success and managed publication still require their own evidence. The absence of newly discovered lineage events is not proof that a job is still running, failed or completed.

## 9. A performant storage-mediated OpenLineage protocol

**TDD integration:** new D16 subsections, D03, D06–D07, D09, D15, D17–D18. **Supersedes:** live-receiver portions of the older `03_ADR_OPENLINEAGE.md` and RF-T004 in the addendum.

### 9.1 Keep the public format and storage protocol separate

OpenLineage defines observation records, including runtime and design-time events. It does not supply Rustflow's execution permissions or a complete durable object-discovery protocol. [S27] The base schema inspected here has run identity and event time but no universally required event ID/producer sequence for all records. [S30]

Therefore define a **storage profile around unchanged OpenLineage payloads**. It describes complete-object publication, object identity, discovery, integrity, optional producer ordering, retention assumptions and finalization. Do not force every event producer to change its OpenLineage schema. A sidecar manifest or storage envelope can supply the additional fields.

Three capabilities should be published, not silently mixed:

| Profile | Requirements | Performance/completeness claim |
|---|---|---|
| `FILES_COMPAT` | Explicit directory/prefix; supported completed event files; source object identity policy | Generic compatibility. Bounded scans may leave discovery incomplete; arbitrary late keys require rescan |
| `INDEXED_BATCHES` | Registered heads, immutable bounded manifests/segments, durable publish order, retained cursor path | Incremental discovery proportional to active heads and new segments, under P05 assumptions |
| `SEALED_ATTEMPT` | Complete immutable final manifest for a registered producer generation | One-time final import, with separate amendment registration for later corrections |

These are proposed profile names, not implemented configuration fields. Local storage is the reference implementation. A producer helper can support the efficient profiles, but Rustflow's core needs only a reader and verifier.

### 9.2 Indexed layout and publication rules

An illustrative source layout is:

```text
producer-A/generation-7/
    head.json                       # producer-owned publication pointer
    manifests/000001-<digest>.json  # immutable; previous-manifest identity
    segments/<digest>.jsonl         # immutable complete batch
    ...
    final-<digest>.json              # optional generation seal
```

A manifest supplies profile/schema version, producer/generation identity, immutable segment locator/version, byte length, integrity digest, record count, and previous-manifest linkage. Optional per-record IDs and semantic ordering information are separate from the manifest's **publication** sequence. Publishing old event-time data in a new segment is valid. Publication order does not by itself prove the order in which the original observations occurred.

A producer completes and durably publishes segment bytes first, then the immutable manifest, then its head through the qualified storage operation. One writer owns each head; concurrent writers use separate generations/heads or a tested conditional-update protocol. Local staging uses a temporary file followed by the qualified no-clobber/rename-and-sync publication procedure. Remote objects are referenced only after complete publication. Readers ignore temporary/unsealed objects.

Rustflow receives read/list permissions for the source. It never updates `head.json`, compacts producer segments, writes acknowledgement files or deletes events. A producer-side compactor is a separate tool and must preserve receipts/identities or provide explicit replacement manifests. The source owner controls retention; premature deletion creates an observable gap.

### 9.3 Registration and finalization are necessary for the fast claim

Register the expected source/generation with the task attempt when launching an instrumented job, or through explicit source configuration. A bounded source catalog can discover additional producers; its scan/index cost is accounted separately. Do not silently stop observing unexpected emitters and then label the whole system complete.

A `COMPLETE` event is not a storage seal. A runtime may finish and later produce schema enrichment, quality observations or corrected metadata. Keep its generation active until the source's declared seal/retention policy closes it. To stop polling completed generations without missing later updates, require a discoverable amendment mechanism or report that the closed view is final only under its source contract.

This resolves the apparent conflict between fast startup and arbitrarily late events: **old event time is allowed; unannounced writes to forever-unwatched keyspace are not compatible with complete constant-work discovery.**

### 9.4 Durable ingestion stages

Use three independent progress positions:

```text
source objects discovered
        ↓
validated observation bytes and ingestion receipts durably retained
        ↓
semantic projections applied through a known watermark
```

The durable receipt identifies source profile, immutable object/version/digest, record framing position and projector/schema versions. Commit the receipt only with, or after, the required retained bytes. A crash after bytes but before receipt permits harmless rereading; a receipt before bytes is forbidden. Projection lag is visible and replayable from retained observations.

Do not label a receipt “complete” for an entire segment after importing only its first page. Use a frame-level prefix or explicit processed-range representation, and seal whole-object completion only after all required checks succeed. Streaming digest verification may finish after frames were parsed; those frames remain provisional and cannot satisfy a required observation contract until the object's integrity decision is known.

Large optional lineage backlogs should not monopolize the owner. Interleave bounded ingestion batches with execution reconciliation. Required observations gate only the actions that depend on them; unrelated work can progress. An incomplete optional projection is labeled stale/incomplete rather than blocking every workflow forever.

### 9.5 Identity and deduplication

Distinguish **physical receipt identity**, **producer event identity**, **payload storage identity**, and **entity/run identity**.

A receipt such as `(source, immutable-object-version, frame-index)` makes replay of the same object idempotent. A qualified `(producer, generation, event-id)` can deduplicate republished events; conflicting payloads with that ID become an integrity conflict. Identical JSON bytes alone cannot prove that two otherwise distinct observations are one logical occurrence. Deduplicate payload storage by digest when useful, but preserve occurrence references and uncertain multiplicity.

A single OpenLineage run may belong to several received records, and a Rustflow attempt may launch multiple child runs. Parent-run fields aid correlation, but source registration and authorized scope establish the permitted relationship. An arbitrary string in a facet does not grant execution authority.

### 9.6 Incremental, out-of-order projection

Keep raw supported observations or explicit retained capability-loss records; update only affected job/run/dataset/facet indexes. Standard facet replacement is whole-facet replacement, not recursive field union. [S28] For one qualified producer ordering, track the latest applicable facet with provenance. Across incomparable observations retain alternatives/conflict status instead of choosing arrival order as truth.

Dataset schemas belong to the proper run/version/time context. A late historical schema must not overwrite an unrelated current dataset snapshot merely because it arrived last. Missing START, conflicting terminals, unknown facets, incomplete batches and missing predecessor manifests have distinct diagnostics.

A per-key append log plus indexed current candidate can avoid rebuilding all history for each event. An unknown custom facet is bounded passive data, not a new parser/plugin loaded from `_schemaURL`. Schema documents are pinned locally; ingestion does not fetch arbitrary URLs. Separate format validation from a producer's trustworthiness and completeness claims.

**Retention and redaction must not conflate identities.** Source OpenLineage objects are unchanged and producer-owned. When the selected privacy policy forbids retaining source bytes, validate their integrity in bounded processing, redact or omit the prohibited fields before internal persistence, and retain separate source-version/digest, retained-payload digest, redaction-policy identity and replay-capability metadata. A sanitized record is not labeled a byte-identical raw source copy. Required correlation fields that cannot safely be retained make the corresponding observation contract incomplete or unsupported; do not store a secret merely to keep a lineage field. Here, an internal “raw journal” means retained evidence before semantic projection, with its capture/redaction policy explicitly recorded. Rebuilding full original detail requires permitted retained source bytes or continued access to the original source, not just a redacted projection.

### 9.7 Producer ergonomics and cost

OpenLineage's Python file transport documents local/remote filesystem support, but describes its purpose mainly as integration testing and warns about cloud append behavior. [S29] Compatibility with that format is useful; production durability, collision-free names, complete publication and efficient manifests need separate tests.

A small producer may write one complete event file per event. A high-volume producer should write bounded segments to amortize file creation, HTTP operations and database receipts. Seal a partial segment at task completion or a bounded flush interval. Do not wait indefinitely for a target batch size.

Rustflow is not responsible for bounding a third party's entire event-store growth. Local quotas, source retention and producer rate limits are separate responsibilities. A read-only importer can bound its own memory, CPU and internal retained bytes; it cannot prevent an uncontrolled producer from filling a shared filesystem.

## 10. Local and remote I/O optimization

**TDD integration:** D02, D07, D10, D16–D17. **Existing work:** LF-T007, 026–027, 032–036; new replay tasks in §20.

### 10.1 A small storage-reader boundary

The reader exposes bounded discovery pages, immutable/version-conditioned reads, capability metadata and classified errors. It returns streaming bodies, not an unbounded `Vec` of all objects or bytes. File descriptors, network requests and decode buffers have separate permits charged to one budget.

The Rust `object_store` API is a documented candidate for common local/cloud operations, range reads and conditional request options. Its retry settings are configurable. [S31–S32] Qualify the selected build/features and endpoint; do not expose arbitrary URLs or cross-bucket credentials from untrusted event payloads. A local adapter need not initialize cloud providers or TLS.

### 10.2 Reduce remote operations before adding concurrency

Use registered heads instead of broad bucket lists. Read a small manifest once, batch its object operations, and avoid issuing HEAD followed by GET when one bounded conditioned GET safely supplies the required metadata. Reuse a client/connection pool for the invocation. Deduplicate in-flight reads for the same immutable object.

S3 documents concurrent connections and byte-range reads as performance tools. [S21] Its listing API returns bounded pages and opaque continuation tokens, with ordering differences between bucket types. [S22] These facts support capability-specific adapters, not a universal permanent filename cursor.

Avoid request-per-field/schema/facet designs. For a useful 10 KiB event, HTTP setup can dominate JSON decoding. Segmenting events changes that ratio without requiring a faster JSON parser. Instrument requests per new event and per no-op resume as primary metrics.

### 10.3 Separate I/O concurrency, CPU parallelism and write admission

Fetch into bounded buffers; decode/validate in CPU-sized batches; commit through the one owner. A slow database must backpressure decoding, which in turn reduces new reads. Use explicit capacities rather than spawning all discovered reads and hoping an outer semaphore saves memory after task allocation.

Select concurrency from measured latency, object size and throughput, then clamp to memory, descriptor and provider limits (§5.10). A fixed “four times cores” rule is not universally appropriate: one core can sustain many waiting network requests, while a many-core machine with little available memory may need very few large transfers.

Connection reuse must respect endpoint/authentication scope. Resolve credentials only for an explicitly selected source, avoid repeated provider discovery, and handle expiration without persisting secret values. Requests and retries finish or cancel under the invocation's bounded shutdown rules; an awaited CPU blocking task cannot be assumed to abort instantly.

### 10.4 Read-ahead, ranges and projection pushdown

Prefetch only known needed segments/manifests, with measured remaining budget. Mark speculative bytes separately. If the reader exits after a small amount of work, discard/retain its local cache according to explicit policy and charge wasted transfers.

For two serial range reads separated by an irrelevant gap `g`, coalescing saves roughly one request latency but transfers `g` additional bytes. A simple model favors coalescing when `g/W < L`; parallel requests and server behavior alter that threshold. Test it rather than use one global gap constant.

Range reads need object-version binding so different pieces cannot come from different versions. An S3 ETag is not universally the payload's cryptographic digest; multipart/encryption details matter. [S24] Preserve a separate integrity digest or qualified checksum contract.

Projection/filter pushdown is valuable for **already validated local inspection indexes** and selectively requested data artifacts. It is not a license to skip unvalidated parts of a new event object when the claim requires full parse/digest validation. Whole-object hashes require whole-object bytes unless independent trusted chunk verification exists.

### 10.5 Retry and negative-cache policy

Retry only eligible reads/requests, with finite attempts, elapsed-time and byte/request budgets; use jittered backoff and classify authentication, missing-version, malformed-data and permanent capability failures separately. A library's retries plus an outer retry loop must not multiply invisibly. Observe aggregate attempts and throttling.

AWS describes retry behavior and scaling-related throttling, but its latency-oriented examples are workload-specific. [S21, S23] Rustflow should not automatically hedge every request: duplicate reads consume bandwidth and money, and a short-lived invocation may leave paid useless work. Tail hedging is a conditional experiment for immutable idempotent reads only.

Negative caching needs a scope/version and expiry consistent with its guarantee. “Object missing” under an unfinished producer generation must not be cached forever. Authentication failure is not an empty source. A conditional-response token validates object state, not an entire external workflow.

### 10.6 Cache hierarchy and compression

Prefer a small metadata cache and explicitly sized local immutable-object cache. Key entries by source scope, version and integrity identity, not an unauthenticated path alone. Keep source observations distinct from disposable derived projections. A cache lost on process exit is acceptable only when its miss cost is understood.

Start with a simple bounded policy. Scan-heavy imports can evict hot heads and schemas; partitioning metadata from bulk segments may solve this without a sophisticated frequency estimator. Admit large one-use objects only when the break-even analysis supports it. Never hydrate a giant remote cache at startup just to claim hits afterward.

Compress producer-owned observation segments only through an explicit supported storage profile, with bounded decompression bytes, depth/work, corruption checks and independently framed restart points. Compression pays when saved transfer/storage cost exceeds compression/decompression and lost random-access cost. Small metadata often should remain uncompressed. This does **not** amend LFAR/1 archive compression automatically; D14 remains separately versioned.

### 10.7 Local filesystem behavior

For local small workloads, direct bounded file reads and SQLite operations are the reference path. Do not require an asynchronous cloud abstraction to wrap every tiny local operation. Use directory sharding when entry counts justify it, avoiding one enormous flat event directory and avoiding deep paths that inflate metadata operations.

On HDD or high-latency network storage, random reads and parallel seeks can be worse than sequential bounded batches. On warm SSD caches, thread setup can dominate. Qualify file locking, rename/install, sync and snapshot assumptions for the exact filesystem; a fast benchmark on ext4 does not establish equivalent APFS/NTFS crash behavior.

## 11. Transactional metadata performance

**TDD integration:** D07, D09–D11, D14, D17. **Existing work:** LF-T005, 014, 016, 019, 025–027, 033–034, 052.

### 11.1 Retain one metadata owner

SQLite remains the embedded metadata candidate. Ordinary local operation requires no database server. Do not add PostgreSQL, DuckDB or a second journal simply to obtain an impressive ingestion throughput number. Separate large cold observation/artifact bytes from hot transactional columns while retaining durable references to them.

Use short explicit transactions, prepared statements and bound parameters. Do expensive parsing, network access and file hashing outside the transaction. Group compatible inserts and projection updates by touched key. Avoid a generic object mapper that repeatedly serializes complete records and rediscovers the same rows for every state transition.

The selected SQLite build must contain the documented WAL-reset fix, as already required by LF-SEC-015; the official WAL documentation describes the affected concurrency conditions and fixed versions. [S17] Verify the **actually linked build**, not merely a package declaration. No new exact dependency pin is asserted here.

### 11.2 Design indexes from operations

Candidate hot access paths include:

| Operation | Candidate index shape / representation | Important limit |
|---|---|---|
| Load pending attempts | `(workspace, run, active_state, attempt_id)` or a maintained active table | Do not decode all terminal payloads |
| Find due work | `(workspace, eligibility_time, stable_tie_breaker)` | Calendar/clock semantics remain explicit |
| Propagate dependency change | `(definition_id, upstream_output_id, consumer_id)` | Named outputs remain distinct |
| Find reusable result | `(computation_id, output_name, policy/version)` | Recheck availability and current eligibility |
| Locate received object/frame | Unique `(source_id, immutable_object_id, frame_position)` | Object identity cannot mean mutable filename only |
| Update facet projection | `(entity_scope, entity_id, facet_name, producer_generation, order_key)` | Unordered/conflicting observations retained |
| Page history | `(workspace, run, sequence, unique_id)` with keyset cursor | Same declared read cut across pages |
| Find retention candidates | Maintained eligibility index plus final authoritative root recheck | Index is not deletion permission |

These are design shapes, not drop-in SQL migrations over a repository that was not supplied. Exact schemas, selectivity and write amplification must be measured. SQLite documents covering indexes and index-assisted search/sort, while `WITHOUT ROWID` has workload-specific size/performance trade-offs. [S18–S19]

Every extra index charges writes, cache space, disk and backup bytes. Do not index every field of every custom facet. For rare exploratory queries, a bounded deliberate scan or rebuildable analytics export can be cheaper. Add an index when a representative query's savings exceed its measured lifetime maintenance cost.

### 11.3 Durable group commit, not asynchronous success

D07 already permits bounded batching of compatible facts. Extend the tests and counters rather than invent a weaker acknowledgement tier. A worker launch permit, external intent or accepted revision becomes usable only after its required durable boundary. Multiple independent permits can share a commit; a dependent successor cannot use a predecessor's merely buffered success.

A parser batch can be larger than a commit batch. Large raw bytes may be installed once in an immutable internal segment; a short metadata transaction then references it and advances validated receipts. A crashed unreferenced segment is an orphan for later safe maintenance, not a half-accepted event batch.

Verify runtime pragmas/capabilities rather than assuming a requested setting was applied. SQLite can ignore unknown pragmas; its documented `data_version` is connection-local and is not a portable workflow revision number. [S20] Maintain Rustflow's own durable revision/watermark identities.

### 11.4 Checkpoint and last-close cost belong to ephemeral latency

WAL checkpoint frequency trades write amortization against read cost and retained log growth. Long-lived readers can delay checkpoint progress, and closing the final connection can perform checkpoint/cleanup work. [S17] A benchmark ending before database close understates Rustflow's end-to-end cost.

Keep UI/read transactions brief, with a selected immutable/as-of cut and content pins rather than a live transaction held while a browser reads slowly. Schedule bounded checkpoint work at explicit safe points or under a WAL-growth policy. Do not disable checkpointing without accounting for accumulated debt and eventual work.

A persistent-WAL/explicit-checkpoint configuration is an optional profile, not the baseline merely because it reduces exit latency. It must prove retained WAL handling, reopen, backup, concurrent inspection, disk-full behavior and bounded growth. Do not delete WAL files directly or copy only the main database while committed records remain outside it.

### 11.5 Avoid hidden database work

Use query-plan and row/step counters where supported to verify high-frequency access paths. Retain a performance regression fixture with large terminal history and a tiny active frontier. Exact internal planner text may vary across SQLite versions; assert access behavior and measured work, not a brittle string snapshot alone.

Do not run full `VACUUM`, full integrity scans or all-history statistics refresh on every invocation. Use explicit maintenance, bounded incremental operations where qualified, and periodic integrity work with recorded scope. Do not weaken the mandatory checks for a newly imported untrusted database just because trusted local reopen is cheaper.

The existing redb alternative remains a bounded qualification fallback, not a requirement to maintain two first-class storage implementations indefinitely. Compare equivalent persistence, indexes, recovery and inspection needs before selecting it.

## 12. Managed artifacts, publication and retained history

**TDD integration:** D03, D05, D10–D11, D14. **Existing work:** LF-T007, 015–016, 024–027, 032–034.

### 12.1 Keep payloads out of the coordinator's object graph

Pass typed artifact references and explicit small scalars. A multi-gigabyte dataset should never become a Python object or a complete Rust buffer in the coordinator just to pass between tasks. Stream hashes and copies with buffers charged to the shared budget. Preserve the small scalar path; writing every integer through a separate file is avoidable overhead.

If source and destination can safely reference the same accepted immutable artifact, reuse the reference instead of copying. If another task needs a mutable working copy, make the copy or qualified clone explicit. Named outputs have independent identities so a changing log/diagnostic output does not invalidate a dataset consumer.

### 12.2 Preserve final-byte verification

The current D10 protocol stops/quiesces writers, verifies final bytes through contained handles, completes durability and then commits references. This is the safe baseline. Hashing a worker's stream during execution is useful but insufficient if that worker can later mutate the file.

A qualified single-pass path needs a precise proof: the authoritative writer controls all writes, the final content becomes inaccessible to further mutation before digest acceptance, byte counts and closure are confirmed, and required barriers complete. The test must include another open writer handle, delayed writes, truncation, replaced paths and process crash. Until it passes, retain the final read and count its cost.

For external inputs, capture once to immutable managed content when appropriate, then reuse that capture's digest across consumers. A remote versioned read may avoid local copying under its qualified backend contract. Neither a post-hoc digest nor a preflight mtime establishes which bytes an arbitrary processor consumed during a concurrent mutation.

### 12.3 Candidate-map scaling

D03/D11's full candidate map provides clear identity and inspection but can amplify sparse updates. First keep one baseline map plus a bounded in-memory/derived overlay, materializing canonical output only at the boundary that requires it. Reuse immutable descriptions and schema instances; do not deep-copy every output for each check or UI request.

If canonical full-map serialization remains material at the target scale, propose a versioned canonical persistent-map representation with explicit migration/reader support. Bound overlay chain depth, key lookup cost and flattening work; otherwise avoiding writes now merely creates a long-chain read penalty later. Preserve fresh acceptance event IDs and stale-plan detection even when the content root repeats.

A microbenchmark must distinguish “update one internal map entry” from “produce the required canonical candidate, bind checks, durably publish and close.” Only the latter establishes publication performance.

### 12.4 Checks and comparisons

Cache check verdicts by exact result, check implementation, effective configuration and relevant environment. A new validation rule can use an existing immutable artifact without rerunning its producer. Independent checks can execute concurrently within ordinary resource budgets, but publication waits for all required blocking results.

Do not run expensive profiling/count queries after every task unless the declared observation/check policy requires them. A count acquired as part of execution is different from an additional full scan. Record sample/exactness and acquisition cost. Samples are diagnostic; they cannot replace exact content equality for conservative reuse.

Specialized processors may compute checks efficiently near the data. Rustflow passes an explicit validation task/contract to that processor or receives separately qualified evidence; it does not become a generic data-profiling engine in the control plane.

### 12.5 Garbage collection, backup and erasure

Maintain candidate eligibility incrementally, but preserve the final root/pin recheck and DELETING-before-unlink ordering. Do not run a full object inventory every time a task finishes. Execute bounded maintenance when explicitly requested, at a qualified threshold, or in a finite maintenance invocation. No invisible daemon is introduced.

The coarse content guard in D07/D10 is a reasonable correctness-first baseline. Measure lock wait under long exports/readers before introducing finer pins or epochs. A refined scheme must prove that pin acquisition and deletion cannot race; lower lock contention alone is not sufficient evidence.

Backups use a completed consistent metadata snapshot and its referenced content closure. Deduplicate unchanged immutable blobs in a backup target only with verified target availability/integrity. Charge new snapshot and manifest bytes, not just new artifact bytes. Restore remains an inactive new incarnation unless using the separately designed portable checkpoint protocol (§15).

Retention and privacy affect performance: raw observations may include SQL literals, paths and sensitive metadata. Apply the declared retention/redaction policy before keeping unnecessary payloads. An authorized loss of replay capability is recorded; no silent garbage collection of producer-owned source events occurs.

## 13. Hardware-aware resource governance

### 13.1 One budget, several owners

Use one resolved invocation resource profile with sub-budgets owned by existing components. Add observation-specific limits to `supporting/limit_catalog.json`, preserving the original limits rather than replacing them with a single number.

New limit categories should include active source heads; discovery pages/objects/work per invocation; manifest depth and total declared segment bytes; compressed and decompressed bytes; record/facet/key counts and bytes; pending parse/projection bytes; remote in-flight requests; connection/descriptors; in-flight read bytes; retry request/byte/time allowance; internal observation-retention bytes; cache bytes; and projection/maintenance work per reconciliation turn.

Each limit needs a unit, owner, admission point, exhaustion behavior and qualification test. Source incompatibility, resource exhaustion and incomplete optional observation are distinct results. A single valid event with pathological nesting, enormous schema or huge numeric strings must not bypass aggregate limits.

The existing catalog leaves numerical defaults for B02 approval. This report does not pretend arbitrary constants are qualified defaults. Resolve candidate values through §17, materialize them in the effective profile, and record the profile identity in every benchmark. Runtime adaptation is permitted only within a tested policy and hard ceiling.

### 13.2 CPU capacity is not just logical core count

Use operator-specified limits first, then qualified container/affinity/quota information and a conservative portable estimate. Rust documents that `available_parallelism` is approximate, may miss restrictions and is unsuitable for hot-loop calls. [S33] Query at admission or controlled refresh boundaries, not per record.

A fractional CPU quota should constrain aggregate runnable work even if the worker-count type is integral. Heterogeneous cores, SMT, Windows processor groups, NUMA and shared-host throttling can make a thread count a poor capacity estimate. Explicit hard limits and small-work serial paths matter more than chasing nominal cores.

Keep worker scheduling reservations separate from enforcement. A declared two-CPU Python task may internally start many threads unless an adapter or OS profile constrains it. Translate budgets to supported child settings only when the processor contract allows it; otherwise report reservation versus observed consumption honestly.

### 13.3 Memory is an end-to-end quantity

Budget the coordinator, supervised helpers, worker processes, UI process and relevant retained mappings. Report coordinator RSS separately for the approved fixture, but also total simultaneous process-tree usage and memory-time. Do not add independently observed peaks and label that sum a measured simultaneous peak.

A parser helper used to contain malicious input is not “free” memory outside the coordinator. Include native-library allocations and allocator-retained pages. OS page cache, shared mappings and remote executor resources need clearly defined accounting rather than being implicitly counted twice or ignored.

Under pressure, reduce prefetch, parse batch size, cache admission and live descriptors before failing. Spill complete mapping validation where safe. Impossible work fails early with an explicit capacity diagnostic, retaining accepted state. Do not silently disable checks, redaction, durability or required evidence to fit memory.

### 13.4 Portable instruction paths and allocator choices

Release binaries need the declared target's supported instruction baseline. `target-cpu=native` is not a portable distribution policy. Rust's code-generation and Cargo profile documentation expose target-feature, optimization and link-time options, but they do not select a universal best combination. [S36–S37]

Where supported by qualified libraries, runtime dispatch can accelerate hashing/parsing on newer x86-64 or ARM64 while retaining the portable implementation. Test feature-disabled/emulated-negative paths for illegal instructions and identical results. Do not ship a GPU dependency for orchestration metadata.

Start with the ordinary allocator. Consider an alternative only after allocations, retained RSS or contention dominate a representative workload. Measure startup, short-process teardown, fragmentation, idle retained pages and low-memory behavior—not just throughput in a long-running benchmark. A faster allocator that breaks a small-memory fixture is not automatically an improvement.

### 13.5 Adaptive control should be cheap and explainable

Prefer coarse hysteresis-based adjustment within fixed caps: increase read concurrency while measured useful throughput improves and memory remains available; reduce it on sustained backlog, throttling or reservation pressure. Do not rebuild a predictive model or probe the network on every tiny run.

Persist optional performance hints separately from correctness state, scoped to adapter/version, endpoint class and resource profile. Stale hints may affect initial tuning but cannot change guarantees or exceed caps. Automatic cold-start calibration is opt-in or development-only if its cost could outweigh the workflow.

All adaptations that alter workload semantics, fairness, capacity acceptance or declared guarantees require a versioned decision. Ordinary buffering/concurrency tuning within the qualified profile can remain implementation policy, with the effective settings observable.

## 14. Logs, inspection, builds and maintenance economy

### 14.1 Essential evidence with low allocation overhead

Persist stable reason codes, typed identities and small evidence references instead of formatting large human-readable explanations on every transition. Render full explanations when inspected. Do not discard the information necessary to regenerate them. Skip optional trace construction at disabled call sites; cap high-cardinality profiling labels.

Managed logs stream independently of control messages. Redact across chunk boundaries, retaining at most the required overlap/state under the declared matcher. A multi-pattern matcher such as Aho–Corasick is a documented candidate for many literals, but its automaton size, build time, match semantics and worst-case output require qualification. [S40] For a handful of short secrets, a simpler implementation can be cheaper. No benchmark mode bypasses known-secret redaction.

Full runtime profiling is opt-in and sampled/bounded when appropriate. Compare profiling off, counters-only and full tracing. Counter collection must not create a lock per edge or a heap allocation per byte. Retain real failure and truncation facts even when optional profiling is disabled.

### 14.2 Inspection cost scales with the requested view

Use keyset pagination over a recorded cut. Fetch hot summary columns first and load raw payloads on demand. Virtualize large tables and graph expansions. The browser should not download or lay out a million mapped nodes to show a summary.

Exact all-history aggregates either use a maintained projection with explicit freshness or pay the scan. Do not display a stale cache as a current exact count. Query rows, bytes, graph nodes and server-side execution work are independently bounded.

Serve prebuilt UI assets only in the explicit inspection mode. No UI server or asset decompression belongs on the core scheduler path. Offline exports remain passive and self-contained; expensive report rendering is charged when requested.

### 14.3 Build and distribution optimization

Establish a release baseline, then compare ordinary optimized builds, ThinLTO/full LTO candidates, codegen-unit choices, debug information packaging and stripping. Measure native startup, binary pages touched, throughput, peak memory, package bytes and build/maintenance cost together. Optimize-for-size may improve instruction-cache/startup behavior but can hurt hot-loop speed; choose from data.

Profile-guided optimization is a later conditional experiment. Rust's documentation specifies instrumented training followed by profile-use compilation. [S35] Train on a representative mixture, retain the training corpus and compiler identity, and test held-out small/large/local/remote workloads. A PGO binary trained only on a large replay benchmark can regress help/version or unusual error paths.

Feature-gate optional remote providers and convenience integrations so local distributions do not pay unnecessary dependency size or startup work. Do not split public packages into a confusing matrix merely to win one archive-size metric. Record the exact features and capability consequences.

### 14.4 Documentation and qualification overhead

One authoritative task ledger and generated indexes are sufficient. Do not write a large evidence bundle for every trivial local helper test. Use detailed retained artifacts at actual acceptance boundaries and reproducible batch reports for routine development. Link raw traces rather than embedding duplicates in several reports.

Qualification effort is a real optimization cost. A platform-specific unsafe path, new storage backend or identity format must save enough user cost to justify maintaining its fault tests, release matrix and migration support. Reuse the same semantic oracle across optimized paths so added implementations do not create independent meanings.

## 15. Portable ephemeral execution: cheap storage does not mean free recovery

### 15.1 Two supported intentions, different qualification boundaries

The local profile keeps authoritative metadata and artifacts on persistent local storage. A new process on that host can resume. The portable profile allows a new machine or short-lived invocation to continue the same logical workflow; it needs accessible durable control state in addition to retained observations.

Lambda is a useful hypothetical host, not a promised integration. Its documented execution-environment lifecycle does not guarantee that later invocations reuse the same local environment. [S26] A local SQLite file in temporary storage cannot be the only authoritative history for that profile.

### 15.2 Observation replay cannot reconstruct all execution authority

OpenLineage can describe observed jobs and datasets, but does not necessarily contain unsubmitted intent, approvals, native retry budgets, resource reservations, workspace generation, accepted-result CAS history or unresolved effect submission. Losing those records cannot be repaired by treating lineage as a substitute scheduler log.

Keep a distinct control checkpoint/delta format, retaining the single semantic kernel. Cross-host loading must validate logical workspace identity, current ownership/fencing state, required schema readers and external-effect reconciliation. It must not revive obsolete local process IDs or permissions.

### 15.3 Do not use inert backup restore as automatic resume

D14.2 and LF-OPS-011 intentionally restore a backup into a **new inactive incarnation**. That protects users from accidentally repeating external actions from a copied archive. Portable continuation needs a different, explicitly authorized operation over the **same logical workflow** with a new current owner and reconciled independent jobs.

These operations must have different formats/capabilities or unmistakably different entry points. Optimizing away that distinction would create a correctness defect. A portable benchmark must include checkpoint load, external ownership checks, useful work, durable checkpoint publication and exit.

### 15.4 Bounded candidates for portable state

**Candidate A: whole immutable state snapshots and a conditional head.** Simpler to reason about for small state and infrequent wakes. The snapshot is a consistent exported control state, not a copied live SQLite main file. Publish referenced bytes, then advance the head conditionally. Include validation, bandwidth and contention cost. Establish a maximum supported state size/wake rate rather than promising scale independence.

**Candidate B: immutable control deltas plus periodic snapshots and a conditional head.** Avoids the quadratic cumulative upload in P13, but requires a rigorously defined replay log, sequence/gap handling, deterministic state transitions, snapshot compaction, retained-reader roots and owner/effect protocol. Do not implement it merely to avoid admitting that a transactional backend could be simpler.

**Candidate C: qualified shared transactional state.** A database such as PostgreSQL can be an optional deployment choice once multiple hosts and concurrent users actually need shared authority. It is not required for local runs. Compare operation cost and maintenance against a custom object-store journal, not against a straw-man always-on heavyweight orchestration platform.

**The portable durability barrier precedes permission, not merely process exit.** If an external job may start after a locally committed intent but before that intent reaches the authoritative remote checkpoint, a crash can lose the only record of the job. Therefore the selected portable profile must durably register the intent/permission in the shared authority before dispatch, and must durably register accepted outcomes before acknowledging them. This may require more checkpoint or transaction operations than the number of invocations. Include those operations in the cost model; a once-at-exit upload is not a sufficient protocol. A failed head update after dispatch retains uncertainty and triggers reconciliation, never a clean retry.

S3 provides conditional writes useful for per-object compare-and-set patterns. [S25] They are not a transaction spanning multiple objects or an external job service. Nor does strong object consistency [S41] make several listings/reads a single snapshot. External job submission still needs stable idempotency and uncertainty handling across crashes and competing owners.

### 15.5 Checkpoint cadence as a cost trade-off

A simplified stationary model makes the trade-off explicit. Let `H_s` be snapshot bytes, `δ` delta bytes per update, `m` updates between snapshots, `a` cost per uploaded snapshot byte and `b` amortized cost per replayed delta byte per update under a uniform replay-position model. Then:

```text
modeled cost/update C(m) = a·H_s/m + b·δ·m/2
continuous minimum m* = sqrt(2a·H_s/(b·δ))
```

Differentiate: `C'(m)=−aH_s/m²+bδ/2`; setting it to zero gives the expression, and `C''(m)=2aH_s/m³>0` establishes a minimum for positive inputs. Choose nearby legal integers and clamp to maximum replay bytes/time and retention bounds.

This is **P16**, a conditional optimization of the stated model, not a production tuning constant. Actual restore frequency, growing state, variable delta sizes, compaction, failures and cloud billing alter the objective. Use measured values and a bounded simple policy before any elaborate adaptive mechanism.

### 15.6 Wake amplification and idleness

A store replay model does not require waking once per event. External timers or triggers can coalesce wake hints. The next invocation checks authoritative sources and checkpoints, not just the notification. An unchanged observation prefix may still coexist with a completed job requiring native reconciliation.

Measure invocations per useful transition, no-op startup/shutdown cost, remote requests per wake and checkpoint bytes per useful update. A low-latency wake policy can cost more than a short bounded wait; a long wait can violate the objective of releasing compute. Make the selected lifetime policy explicit and compare complete workflow cost.

## 16. Is an optimization worth its overhead?

### 16.1 Decision procedure

For every candidate record the affected operation, real baseline, asymptotic change, expected constants, memory/storage cost, semantic risks, hardware beneficiaries, likely regressions and a removal criterion. First establish that the candidate attacks a measured bottleneck. Then compare total cost with identical guarantees and accounting boundaries.

Retain a change when it removes provable unnecessary work without introducing material new cost, or when measured improvement meets a prospectively approved margin while other mandatory budgets and correctness gates pass. Otherwise simplify, make it profile-specific, or reject it. Do not retain unused infrastructure because its implementation required effort.

A reasonable **proposed development triage policy**, not an inherited release threshold, is to demand at least a 5% improvement on a named target metric for a complex optional optimization, with confidence sufficient to exclude zero practical benefit and no more than a separately approved regression allowance on protected profiles. Small simple reductions in allocations or mandatory work may be worthwhile below 5%; safety repairs do not need a speed benefit. Final acceptance margins remain the operator-approved PERF-1 decision, not this illustrative triage rule.

### 16.2 Optimization disposition matrix

| Technique | Disposition | Evidence that makes it worthwhile | Stop / reject signal |
|---|---|---|---|
| Capability-lazy startup | Implement baseline | Trace excludes unused subsystems; unchanged outputs | Global init or dependency scan still occurs |
| Durable active-frontier/reverse indexes | Implement baseline | Work independent of unrelated history | Write amplification exceeds saved reads on relevant tiny path |
| Named-output/check-specific invalidation | Implement baseline | Correct downstream work avoided | Untracked dependencies permit false reuse |
| Producer manifests and sealed generations | Implement efficient replay profile | Requests follow active heads/new segments | Producers cannot uphold publication/closure contract |
| Generic directory compatibility | Implement bounded fallback | Real client interoperability | Labeled complete despite unscanned arbitrary late keys |
| Bounded request/parse/commit batching | Implement baseline | Fewer fixed costs at acceptable tails | Batch fill delays small runs or memory grows |
| Separate I/O and CPU admission | Implement baseline | Useful overlap under strict byte caps | Extra threads hurt tiny/local work |
| Prepared environment reuse | Implement baseline | Preparation cost avoided with identity preserved | Lockfile/timestamp substituted for consumed environment |
| Qualified sealed environments | Implement as explicit capability | Revalidation saving exceeds capture cost | Mutation exclusion cannot be established |
| SQLite prepared statements/hot indexes | Implement baseline | Lower steps/allocations on named queries | Over-indexing inflates every write and backup |
| Durable group commit | Implement bounded capability | Independent barriers amortized | Any acknowledgement/launch occurs before required commit |
| Persistent result-map root identity | Conditional format amendment | Sparse publication dominated by full-map materialization | Small states or migration/identity complexity dominate |
| Persistent portable delta state | Conditional deployment profile | Whole-snapshot cost dominates real wakes | Custom journal more costly/risky than transactional alternative |
| Memory mapping derived local caches | Conditional | Measured read/deserialize saving | Hostile input, page faults or retained mappings hurt |
| SIMD JSON / specialized hashing | Conditional, portable fallback required | CPU profiles show these loops matter | I/O dominates; parser equivalence or old CPUs fail |
| Compression of observation segments | Conditional profile | Transfer/storage saving exceeds CPU and access cost | Tiny objects, CPU quota, decompression risk dominate |
| Sophisticated cache eviction/admission | Conditional | Repeated measured scan pollution | Metadata partitioning/simple caps solve it |
| Alternative allocator | Conditional | Allocation/fragmentation dominates | Higher startup or retained RSS |
| Salsa in planner | Conditional narrow experiment | Better total persistent/invocation cost than existing indexes | Fine-grained bookkeeping and reload dominate |
| PGO / aggressive LTO | Conditional release experiment | Held-out cross-profile gain | Training overfit, binary size or portability regressions |
| Reusable Python workers | Existing optional qualification only | Import/startup dominates meaningful tasks | Isolation, credentials, cancellation or leak tests fail |
| Task fusion | Defer semantic amendment | Clear workload need and explicit user semantics | Hidden changed retry/evidence boundary |
| io_uring/custom platform I/O | Defer until proved bottleneck | Standard portable backend leaves measurable headroom | Large platform/test surface for negligible gain |
| Mandatory SQL parser / dataframe engine | Reject from performance core | No established core need | Duplicates processor responsibilities |
| Live lineage receiver / Kafka client | Reject from this architecture | Superseded by operator direction | Reintroduces lifetime/service coupling |
| Synchronous=NORMAL or lost evidence for speed | Prohibited | Not applicable | Changes acknowledged guarantees |
| Bloom-filter-only dedup/reuse | Prohibited | Not applicable | False positives would omit evidence/work |

Bloom filters may be a **prefilter** before exact checks if measured beneficial, never the authority for event omission, availability or content equality. Likewise, approximate cardinalities can guide resource planning, not decide required-output validity.

### 16.3 How to measure implementation complexity

Do not pretend maintainability has a universal numerical unit. Record concrete burdens: new mutable authorities, protocol/format versions, unsafe blocks, platform-specific branches, dependencies, independent caches, new qualification combinations and migration readers. Compare those against the measured user benefit and expected frequency.

An optimization adding a new lifetime/ownership state machine needs a much larger payoff than a local allocation reduction. Prefer fewer correctness-critical components even when two candidates have indistinguishable timing. This is the engineering interpretation of minimizing **system-wide** complexity.

## 17. Hardware coverage and the qualification program

### 17.1 Separate compatibility, capacity and speed

A portable executable, a correctly enforced resource profile and a fast workload are three different claims. Qualify all three independently. The approved-direction Tier 1 families are Linux x86-64/glibc, Linux ARM64/glibc, macOS ARM64, macOS x86-64 and Windows x86-64. Windows ARM64 and Linux musl are Tier 2 candidates. Exact minimum versions, interpreter patches, filesystems and operational defaults remain the B02 profile decision. This report does not silently turn experimental low-memory fixtures into supported minimum hardware.

The performance program should span these **characteristics**, rather than depending on one expensive workstation:

| Stratum | Test purpose | Policy that must remain efficient and correct |
|---|---|---|
| One effective CPU with a strict quota | Function/container, background process and low-power behavior | Inline small work; very limited parallel CPU work; bounded remote overlap; no thread count derived only from physical cores |
| Small memory limit, slow local disk | Expose aggregate buffers, SQLite cache, spool and process overhead | Bounded batches, streaming, prompt explicit resource failure, no silent result truncation |
| Older supported x86-64 ISA | Detect build portability regressions | Generic baseline plus runtime-dispatched qualified acceleration; no unconditional host-native instructions |
| ARM64 Linux and Apple Silicon | Different ISA, caches, allocation and platform facilities | Same canonical bytes, reducer decisions and observation projection; separately measured constants |
| Mainstream 2–8 effective-core system with SATA/SSD | Ordinary development and local production | Cheap two-task workflow and affordable full durability; simple data structures may beat specialized ones |
| Workstation with NVMe and more cores | Large mapped work, fast ingestion, concurrent tasks | Bounded parallel parsing/hashing; do not multiply every nested thread pool |
| Many-core/NUMA server | Identify coordination and memory-bandwidth bottlenecks | Locality-aware pure work only where useful; the metadata lane stays one writer; no presumed linear scaling |
| High-latency or constrained remote storage | Object access dominates CPU | Manifest discovery, larger bounded useful transfers, connection reuse and capped I/O concurrency |
| Intermittent network / throttled service | Tail and retry behavior | Finite retry budget, resumable receipts, no duplicate authoritative action |
| Thermally or power-constrained host | Sustained rather than short-burst behavior | Record throttling and actual clock behavior; do not classify slow valid trials as harness failures |
| Cold fresh instance with empty caches | Portable ephemeral startup and preparation | Charge executable/environment/checkpoint reads, credential initialization, resume and shutdown |
| Warm persistent local filesystem, no persistent process | Intended ordinary ephemeral fast path | Persisted indexes and captured environments are reused without hiding a resident helper |

Candidate exploratory configurations may use, for example, one constrained CPU and a 512 MiB process/container budget to reveal failures. Such values are **stress-fixture inputs**, not approved product minimums. Test larger limits and actual devices separately. Task programs can need far more memory than the coordinator; the supported-workload contract must say so.

Use a covering matrix for ordinary regression screening, but not as a substitute for real acceptance of each required physical boundary. Canonical serialization and reducer tests can run widely; NTFS/APFS/ext4 behavior, process-tree stopping, SQLite durability, ARM instruction dispatch and remote version semantics need their relevant actual environments. A compatibility result at one Python minor or OS endpoint does not automatically cover all intermediate builds.

Do not require a GPU for orchestration. GPU-dependent user jobs are independently managed resource consumers; the coordinator should not gain a GPU runtime dependency merely because the host has a GPU. Their cost and failure state remain part of workflow accounting when such jobs are selected.

### 17.2 Measurement packet

Each confirmation packet contains immutable source/build/fixture/profile identities, exact commands, actual linked SQLite/compiler/library information, CPU/affinity/quota/memory limits, filesystem/device/mount, network/provider region and selected endpoint profile, cache regimes, background interference, clock source, optional observer settings and raw ordered outcomes. Retain proof of setup, not only a configuration text that may have failed to apply.

Measure at least wall-clock latency, CPU time, peak and integrated memory, process starts, active versus idle coordinator lifetime, bytes read/written/hashed/transferred, request/commit counts, queue/parse work, spool and retained-state growth, and setup/cleanup cost. For compressed input record encoded and decoded bytes. For remote retries record both useful bytes and total bytes/requests. A zero-byte response can still incur a request and latency cost.

Use explicit contexts: cold installation, cold process/filesystem, fresh process with warm filesystem, retained compiled definition, retained valid environment, mutable environment requiring verification, empty/full observation backlog, and optional pooled worker when selected. Never call a loaded Python process or resident state service a warm ephemeral baseline without disclosing it.

For request-cost reporting preserve counts and a separately dated price schedule supplied at experiment time. This report provides no current dollar price or invented bandwidth figure. The latency/bandwidth examples in §5 are algebraic illustrations, not provider measurements.

### 17.3 Workload catalog

The following 26 cases define the proposed performance and regression suite. Each case's full setup, metrics, oracle, source task links, environment and evidence path are also in `benchmark_catalog.csv`. All are **PLANNED_NOT_RUN** as product tests. Shared source fixtures and manifests should be reused instead of producing a duplicate evidence directory for every assertion.

#### PB-01 — Startup and clean installation

**Fixture:** Native help/version; passive inspect; two-task offline Python/YAML; fresh processes in cold and warm regimes. **Measure:** Wall/CPU time, process starts, syscalls, network calls, peak/process-tree memory, package bytes.

**Required oracle:** Help/version invokes no Python, DB or network; optional cloud configuration cannot break local use; apply approved VT-PER-002 and installation gates. **Environment:** Native Tier 1 candidates; clean machines. **Integration:** D01, D06, D17, D20; LF-T003, LF-T004, LF-T008, LF-T042.

#### PB-02 — Incremental planning against growing history

**Fixture:** Fixed 10k nodes/20k edges; all unchanged then 1% affected; grow unrelated retained history from 1k to 1m records. **Measure:** Edges/rows/bytes visited, p95, persistent index bytes and update cost.

**Required oracle:** Unchanged plan meets approved VT-PER-003 on reference profile; change work matches affected closure plus bounded index overhead; reference planner agrees. **Environment:** Real embedded store; CPU and memory strata. **Integration:** D05, D07, D09; LF-T014, LF-T016, LF-T031, LF-T046.

#### PB-03 — Output/check-sensitive reuse

**Fixture:** Change producer code with unchanged primary output; change diagnostics only; change required check; delete a retained output. **Measure:** Executed/skipped work and exact per-output fingerprints; all outcomes.

**Required oracle:** Reference semantics agree; unchanged-data propagation stops only when contracts allow; missing artifact and changed checks never become false hits. **Environment:** Native engine and actual files/workers. **Integration:** D05, D11; LF-T016, LF-T024.

#### PB-04 — Construction and environment identity

**Fixture:** Python/YAML equivalent graphs; mutable environment file changed while friendly version/stat hints retained; qualified sealed alternative. **Measure:** Bytes verified, compile/import/preparation cost, cache hit/invalidations.

**Required oracle:** Mutated relevant bytes invalidate or force explicit noncacheability; sealed fast path requires demonstrated exclusion/version binding; no timestamp-only PASS. **Environment:** Prepared offline interpreters; real files and writable races. **Integration:** D03, D04, D05; LF-T009, LF-T012, LF-T013, LF-T015, LF-T049.

#### PB-05 — Graph and mapped-work scale

**Fixture:** 1, 100, 10k and 1m keyed units; high fan-in/out; giant keys; duplicate at final row; empty and cross-product maps. **Measure:** Total work/spool, live frontier, peak memory, counts, key comparisons.

**Required oracle:** Complete duplicate/cardinality validation precedes child dispatch; full lifecycle count exact; approved VT-PER-006 and aggregate caps apply; simulated workers labeled. **Environment:** Local disk quotas and memory-limited profiles. **Integration:** D05, D09, D17; LF-T017, LF-T018, LF-T019.

#### PB-06 — Resource feasibility and fairness

**Fixture:** Mix oldest blocked CPU/memory/named-resource requests with younger disjoint jobs; restart mid-wait. **Measure:** Candidate scans, enqueue/dequeue, wait distribution, reservations, output order.

**Required oracle:** No over-admission, hidden starvation or changed tie-break; report O(R*d) worst-case feasibility cost rather than claiming O(1). **Environment:** Deterministic reference plus real child resources. **Integration:** D09; LF-T018, LF-T019, LF-T023.

#### PB-07 — Filesystem observation publication

**Fixture:** Single/multiple producer immutable files; temporary partial files; link/path replacements; corrupt final digest. **Measure:** Objects read, partial bytes, quarantine records, scratch and wall cost.

**Required oracle:** Read only published complete objects; traversal/links/limits reject safely; corrupt data cannot become accepted evidence; source bytes untouched. **Environment:** Actual supported local filesystems. **Integration:** D07, D10, D15, D16; LF-T007, LF-T035, LF-T036.

#### PB-08 — Late discovery and indexed manifests

**Fixture:** Late object sorts before prior cursor; new registered generation; concurrent head reads; missing/amended manifest; sealed generation. **Measure:** LIST/GET/HEAD counts, source cuts, manifest traversals, completeness.

**Required oracle:** Generic reader finds via complete declared rescan or reports incomplete; indexed reader never silently misses published segment; closed generations not polled absent new registration. **Environment:** Local and real selected object-store profiles. **Integration:** D07, D16; LF-T031, LF-T035, LF-T046.

#### PB-09 — Order-independent observation projection

**Fixture:** Permute START/RUNNING/terminal events; duplicate records; conflicting terminal/facet payloads; absent sequence; unknown facets. **Measure:** Raw/projection bytes, per-insert work, resulting evidence/conflict set.

**Required oracle:** Equal retained evidence sets give equal projection; arrival order does not reopen runs or pick arbitrary winner; native execution remains independent. **Environment:** Reference model, native parser/store, restart tests. **Integration:** D03, D07, D16; LF-T035, LF-T038, LF-T039.

#### PB-10 — Crash-safe replay receipts

**Fixture:** Kill before/after raw stage, journal transaction, segment completion, projector watermark, checkpoint; replay objects. **Measure:** Receipt/data/projection watermarks, duplicate logical rows, recovery suffix.

**Required oracle:** No receipt skips absent durable event bytes; no projection watermark overstates applied facts; duplicate physical delivery harmless; committed facts remain reconstructible. **Environment:** Real processes/storage; separately scoped power-loss setup. **Integration:** D07, D14, D16; LF-T005, LF-T023, LF-T039.

#### PB-11 — Batching and producer latency

**Fixture:** Same total bytes as individual events and capped segments; burst, sparse and heavy-tail production. **Measure:** End-to-end observation latency, objects/requests, producer CPU/memory, parse/commit cost.

**Required oracle:** Timeout/size/count flush all honored; full producer plus reader costs reported; batching never hides terminal evidence or violates sealed publication. **Environment:** Tiny local and high-latency remote. **Integration:** D16, D17; LF-T035, LF-T046.

#### PB-12 — Remote I/O and bandwidth-delay behavior

**Fixture:** Same scoped source over latency/bandwidth strata; full reads versus ranges; concurrent changes/versions; 429/503/credential expiry. **Measure:** Useful/transferred bytes, request concurrency, retry bytes, wall/CPU, reserved/peak memory.

**Required oracle:** Consistent pinned content; finite retry and byte budgets; useful throughput improvement not bought with unbounded requests or memory; native provider tests for claims. **Environment:** Controlled network plus actual provider qualification. **Integration:** D10, D12, D17; LF-T019, LF-T022, LF-T046.

#### PB-13 — SQLite transactions and exit costs

**Fixture:** Independent completions versus dependency chain; short/slow readers; WAL growth; last connection close; disk full. **Measure:** Commit/barrier counts, WAL/DB bytes, shutdown p95, query steps, busy and checkpoint durations.

**Required oracle:** FULL durability verified on linked build; no early ACK/permit; consistent backup; no forced sidecar deletion; output and close costs included. **Environment:** Selected linked SQLite and real local filesystem. **Integration:** D07, D10, D14; LF-T005, LF-T023, LF-T026, LF-T033.

#### PB-14 — Large artifact identity and zero payload copying

**Fixture:** Actual 1 MiB and 5 GiB outputs; final writer mutation; existing object race; optional controlled single-pass path. **Measure:** Bytes read/hashed/copied, peak coordinator and total memory, digest and durable reference.

**Required oracle:** Apply VT-PER-005; exact final bytes verified after quiescence; single-pass only under qualified final-byte guarantee; no payload-sized IPC. **Environment:** Storage bandwidth and memory profiles. **Integration:** D05, D10; LF-T007, LF-T015.

#### PB-15 — Candidate maps and sparse publication

**Fixture:** 1, 10k and 1m result slots with 1 and 1% changes; construction-order permutations; baseline rollback ABA. **Measure:** Canonicalized bytes, copied nodes, root identity, commit latency, retained versions.

**Required oracle:** Current whole-map identity unchanged unless approved successor; proposed canonical root stable across construction order; conflict/freshness guarantees unchanged. **Environment:** Real metadata store; alternate format only when selected. **Integration:** D03, D11; LF-T013, LF-T024, LF-T025.

#### PB-16 — Aggregate memory and adversarial inputs

**Fixture:** Many individually legal events/frames; large unknown facets; deep JSON; decompression bomb if codec enabled; child oversubscription. **Measure:** Reserved/live/peak bytes, external OS accounting, temporary disk, parser work.

**Required oracle:** Finite admission before allocations; no evidence/control fallback on overload; quarantine optional malformed sources without declaring their contract complete. **Environment:** Low-memory, quota, Windows and ARM64 profiles. **Integration:** D09, D15, D17; LF-T019, LF-T035, LF-T036, LF-T039.

#### PB-17 — Logs, redaction and UI history

**Fixture:** High-volume short logs; secrets split at every chunk boundary; many histories; graph pages and static report. **Measure:** Producer blocking, spool, matcher time/memory, page bytes/latency, dropped-optional counts.

**Required oracle:** Required literal redaction preserved; essential facts never dropped; only requested bounded pages rendered; no hidden total-history fetch. **Environment:** Real pipes/files and browser; independent accessibility review. **Integration:** D15, D16; LF-T035, LF-T037, LF-T038.

#### PB-18 — GC, backup and retained-reader interference

**Fixture:** Pinned reader during GC; concurrent production during backup; lost optional cache; million retained references. **Measure:** Run latency with maintenance, scanned roots, writes, guard wait, backup closure.

**Required oracle:** No live deletion, incomplete backup or mutating source observation cleanup; no automatic full sweep on every resume; explicit maintenance cost retained. **Environment:** Real store/filesystem and concurrency faults. **Integration:** D10, D14; LF-T026, LF-T027, LF-T032, LF-T033.

#### PB-19 — Independent jobs and quiescent resume

**Fixture:** Submit external fake job with own durable ledger; lost submission response; coordinator exits; completion then fresh resume; cancel uncertainty. **Measure:** Coordinator active CPU/wall, no-op cost, reconciliation requests, duplicate effects.

**Required oracle:** Independent identity and durable intent persist; no blind duplicate; ordinary local worker cannot be detached; observation COMPLETE alone cannot publish. **Environment:** Actual independent service and real process lifecycle. **Integration:** D08, D09, D12; LF-T006, LF-T021, LF-T022, LF-T023, LF-T031.

#### PB-20 — Portable authoritative checkpoint profile

**Fixture:** Fresh directory/host each invocation; original control checkpoint plus deltas; concurrent owners; loss before/after head CAS. **Measure:** Upload/download bytes, replay suffix, owner generation, effect count, snapshot interval.

**Required oracle:** Portable continuation is not inert restore; no lost committed control state or duplicate external effect; source events remain read-only; unsupported fencing blocks. **Environment:** Optional real remote state profile; not just object-store mock. **Integration:** D07, D08, D12, D14; LF-T005, LF-T022, LF-T023, LF-T033.

#### PB-21 — ISA, allocator and compilation choices

**Fixture:** Portable baseline versus SIMD/allocator/PGO/LTO candidates; cold and warm; held-out hardware and corpus. **Measure:** Latency/CPU, peak/retained RSS, binary size, illegal instruction and parser equivalence.

**Required oracle:** Same semantic results on fallback and accelerated paths; supported CPUs boot; no optimizing away checks; held-out benefit justifies change. **Environment:** Old x86-64, ARM64, macOS/Windows/Linux, CPU quotas. **Integration:** D02, D17, D20; LF-T002, LF-T042, LF-T043, LF-T046.

#### PB-22 — Reuse product-value benchmark

**Fixture:** Prespecified 100-task cost distribution, verified 80% reuse eligibility; 0%, partial and all-miss negative controls. **Measure:** End-to-end total cost, reusable cost fraction, exact results, preparation/cleanup.

**Required oracle:** 3x is evaluated only under frozen secondary protocol; include all-miss regression and extra checks; equality/guarantees match. **Environment:** Fixed reference machines and matched baselines. **Integration:** D05, D17; LF-T016, LF-T044, LF-T046, LF-T047.

#### PB-23 — Full lifecycle and observer effect

**Fixture:** Run, yield, resume, inspect, maintain and shut down; profiling off/on; observation disabled/enabled. **Measure:** Integrated memory, CPU, process lifetime, durable bytes, RPC counts and all failures.

**Required oracle:** Essential evidence in both regimes; optional overhead isolated; no moved producer/helper costs omitted; shutdown/replay cost charged. **Environment:** Approved support/hardware strata. **Integration:** D16, D17, D18; LF-T035, LF-T039, LF-T040, LF-T046, LF-T047.

#### PB-24 — Bounded maintenance and replay liveness

**Fixture:** Backlog exceeds invocation budget while jobs/timers also need reconciliation; old malformed segment and new healthy source. **Measure:** Work per invocation, oldest pending age, cursors, next-work summary, total progress.

**Required oracle:** Checkpoint and explicit continuation preserve pending work; no repeated parse of same blocked object without policy change; bounded fairness prevents backlog starvation. **Environment:** Restarting local process; optional portable profile. **Integration:** D09, D14, D16, D17; LF-T019, LF-T021, LF-T031, LF-T035.

#### PB-25 — Interval repair and time semantics

**Fixture:** Sparse late correction, wide rolling windows, DST/fold, effective boundary and cumulative predecessor chains. **Measure:** Overlaps inspected/reported, affected units, correctness and memory.

**Required oracle:** Appropriate interval index is output-sensitive; genuinely dense closure remains explicit; no false sparse repair or inferred clock certainty. **Environment:** Native reference oracle and pinned timezone data. **Integration:** D05, D09, D13; LF-T028, LF-T029, LF-T030.

#### PB-26 — Projection rebuild and cache invalidation

**Fixture:** Corrupt/missing derived index; changed projector or parser version; rebuild alongside existing cut; truncated journal. **Measure:** Bytes/rows rebuilt, cut consistency, recovery work, source and fact digests.

**Required oracle:** No full rebuild silently charged as warm resume; corrupt authoritative facts block; versioned derived projection may rebuild without changing raw evidence/native authority. **Environment:** Actual database and large retained corpus. **Integration:** D03, D07, D16; LF-T003, LF-T005, LF-T035, LF-T039.

### 17.4 Statistical acceptance without convenient exclusions

Preserve the inherited 20-warmup/200-measured-process proposal where adopted, and distinguish its empirical p95 from inference about the population. For 200 independent observations from a continuous distribution, the nearest-rank empirical p95 is order statistic 190. An upper bound using order statistic `r` covers the true p95 with probability

```text
Pr(X_(r) ≥ q_0.95) = Σ[k=0..r−1] binom(200,k)·0.95^k·0.05^(200−k).
```

The expression follows because the number of observations below the true quantile is binomial. At `r=196` it is approximately **0.97355**; at `r=195` it is approximately **0.93766**. Thus the same 200 samples could support a conservative distribution-free upper quantile bound using sample 196 under those assumptions. This is an explanatory derivation, **not a unilateral replacement of the approved empirical-budget rule**. Correlated trials, changing thermal state or a nonstationary remote service invalidate the simple independent-trial interpretation; use blocked profiles and an appropriate approved inference method.

For comparisons, define the unit of independence as a complete trial or randomized paired block, not individual tasks within one execution or bootstrap resamples. Match process isolation, durability, selected inputs, validation and retained evidence. Randomize within prespecified cache/hardware/workload strata. Include baselines with equivalent obligations; a direct script lacking those obligations is a useful lower-overhead context, not evidence of superiority under equal guarantees.

Freeze the practical margin, stopping rule, number of planned comparisons, tail/timeout treatment and allowable harness invalidity before confirmation. Pilots determine measurement resolution, noise and needed precision. A stopped or timed-out product execution remains a failure/tail outcome; it is not removed because it worsens p95. Report per-profile results as well as aggregate summaries so a fast workstation cannot mask a failing small-memory profile.

Use matched deep-profiling-off/on trials to estimate observer overhead, keeping essential evidence and protection enabled. If a complex optimization only wins within noise, classify it as inconclusive and retain the simpler implementation. Repeat measurements to resolve a specific uncertainty, not until a favorable result appears.

### 17.5 Complexity regression gates before timing gates

Operation counters often reveal a scalability error earlier than timings. In synthetic/reference tests, assert the number of edges, keyed lookups, unreceipted manifests, bytes decoded, candidate scans and writes. Then verify the same counters against the real implementation with minimal instrumentation and measured overhead.

Examples: a fixed affected subgraph must not acquire a factor proportional to unrelated historical attempts; a sealed source generation must not require repeated object enumeration; an unchanged producer head must not download every event; a 5 GiB handoff must not allocate 5 GiB; and a one-row candidate change must report its actual full-map serialization cost until the successor identity format is adopted. Small fixed read amplification can be acceptable; concealed unbounded growth cannot.

Complexity tests do not substitute for hardware tests. A linear algorithm with large allocation, fsync or network constants can still lose to a simpler implementation at the actual workload size.

## 18. Exact changes to the existing design

The following changes are recommended as a versioned **performance-and-lifecycle supplement**, not edits that make earlier validation appear to have covered new scope. Preserve the original TRS/TDD artifacts and their hashes. Add the later operator decisions and this supplement to the authority map, then update current design projections and task links deliberately.

| Amendment | Exact baseline location | Required change | What must not change |
|---|---|---|---|
| PA-01 — Storage-mediated observability only | Addendum `03_ADR_OPENLINEAGE.md`; `04_TDD_IMPLEMENTATION_DELTA.md` RF-T004/RF-T005; TDD D01, D06, D16 | Supersede the live authenticated HTTP collector unit. Add read-only local/object-store replay, producer/plugin conformance and optional export. Real processor plugins remain outside core scheduling. | Keep the optional read-only browser; removing lineage ingestion HTTP does not remove UI capability. No Kafka client or source acknowledgement path. |
| PA-02 — Observation publication/discovery contract | D03, D07, D14, D16; new source-profile schema | Define `FILES_COMPAT`, `INDEXED_BATCHES` and `SEALED_ATTEMPT`, producer registration, immutable object/manifests, closure/amendment, source cuts and three watermarks. | Generic OpenLineage emitters remain interoperable at their declared weaker discovery/delivery profile. No invented completeness. |
| PA-03 — Cheap persistent resumption | D05.3, D06.2, D07.1, D09, D13 | Add active/dirty/frontier/index cut contracts and bounded suffix reconstruction; qualify hot query shapes and output-sensitive repair. | Pure core, one mutation owner, native causal order and explicit unknown state remain. |
| PA-04 — Environment trust and fast reuse | D05.2; D10.1; LF-T015/LF-T049 | Add explicit mutable-validation and qualified sealed-environment profiles; share preparation and captured identities across tasks/invocations. | No lockfile/stat-only proof, unsafe hardlink shortcut, or undeclared code dependency. |
| PA-05 — Independent executor handoff | D08 final-exit rule, D09.3–4, D12 | Distinguish ordinary supervised local segments from independently owned jobs; retain job identities, intent, reconciliation, deadlines and external resource reservations across yield. | No accidental detached local workers, timeout-as-cancellation proof, or blind uncertain resubmission. |
| PA-06 — Portable control continuation | D07, D08 takeover, D12, D14.2–3 | Define authoritative checkpoint reopen separately from backup restore; select whole snapshot, delta profile or transactional state through qualification. | Existing backup restore creates a fresh inactive incarnation. S3 pointer CAS does not fence an already-issued remote effect. |
| PA-07 — Sparse result-map identity | D03.2, D11, D14 format gates | First optimize derived representations; introduce a canonical persistent root identity only after measured need and a versioned encoding/compatibility decision. | Existing whole-map SHA-256/JCS IDs, acceptance-event CAS and check bindings remain until explicit amendment. |
| PA-08 — Unified resource and I/O limits | D09.2, D17.1; `supporting/limit_catalog.json` | Add shared observation/network/parse/cache/checkpoint budgets and bounded adaptation; record actual CPU quota/affinity at bootstrap. | B02 finite defaults are not silently invented; a reservation is not an OS-enforced RSS claim. |
| PA-09 — Full lifecycle benchmarks | D17–D19; LF-T044/LF-T046/LF-T047 | Integrate PB cases, exact performance profiles, cold/warm boundaries, no-op wakes, last-close costs and producer-side cost. Activate approved numeric direction through the versioned performance profile. | Raw samples, all failures, equivalent guarantees, independent review and source qualification remain required. |
| PA-10 — Optional optimization gates | D02, D20, D21; LF-T002/LF-T042 | Record benefit, risk, ISA fallback, dependency/license/build provenance and removal rule for PGO, allocator, SIMD, compression or alternative incremental libraries. | No new core SQL/dataframe engine, no unsafe parser downgrade, no automatic private uv/ty crate coupling. |
| PA-11 — Bounded maintenance and liveness | D07, D10, D14, D16; LF-T026/LF-T033/LF-T035 | Make maintenance debt and unprocessed replay work explicit, resumable and fair to eligible jobs; avoid whole-history housekeeping per wake. | Pins, coarse guard safety, source read-only retention and acknowledged durability stay intact. |

### 18.1 Proposed integration interfaces

These are **logical contracts**, not a claim about an existing Rust API or a dependency lock. Define domain types in the current model boundary and implement I/O in the existing runtime/store components. Do not introduce a second scheduler or writer.

```text
ObservationSource.discover(scope, discovery_cut, page_budget)
    -> DiscoveryPage(objects_or_manifests, next_cursor, completeness)
ObservationSource.read(object_identity, optional_range, byte_budget)
    -> bounded_byte_stream + immutable_version_evidence
ObservationIngest.stage(validated_source, stream, parse_budget)
    -> provisional_event_batch
MutationStore.commit_observations(owner, raw_batch, source_receipts)
    -> durable_ingestion_cut
ObservationProjector.apply(durable_cut, prior_projection_cut, work_budget)
    -> deterministic_projection_delta + next_projection_cut
ResumeReader.load_active(workspace, profile, bounded_query)
    -> active_state + projection_cuts + pending_authority_reconciliation
```

`discover` is paginated; it must not return an unbounded `Vec` of the store. `read` streams rather than returning an arbitrarily large byte array. A source object identity is not just a path; include the qualified immutable version and integrity binding. A range read cannot independently authorize a whole object until the profile's integrity rules establish it. Interface errors distinguish transient unavailable, permanently unsupported, corrupt, incomplete, unauthorized and exhausted budget.

The final commit goes through C04. C02 sees only validated observations and immutable snapshots. File/object-store plugins may be packaged separately; they do not receive a mutable database handle or permission to execute arbitrary schema callbacks inside the owner process. Adapt the exact shape to the actual repository after LF-T001 rather than inventing code that already exists.

## 19. Performance design requirements

The following **44 proposed implementation requirements** make the recommendations testable. “BASELINE” means recommended for adoption in the next baseline; “CAPABILITY” applies only when that capability is selected; “CONDITIONAL_AMENDMENT” requires the named format/lifecycle decision. They are design obligations, not achieved product status. Original LF requirements and their pass criteria remain superior unless a specific approved amendment changes them.

Each requirement is fully stated here. Its linked PB case supplies the acceptance fixture and oracle in §17.3. `performance_requirements.csv` repeats the same information with report locations, proof links and evidence paths for tooling. All statuses are `DESIGN_REQUIREMENT_NOT_IMPLEMENTED`.

### RP-001 — Lazy native capability startup

The native help/version path SHALL perform no workspace, Python, cloud-client or asynchronous-pool initialization. Other commands SHALL initialize only selected capabilities.

**Activation:** BASELINE. **Analysis:** §§6.1. **TDD:** D01, D06. **Tasks:** LF-T003, LF-T004, LF-T042. **Acceptance:** PB-01.

### RP-002 — Persistent active frontier

Resume SHALL query durable active/dirty indexes or replay a recorded missing suffix; it SHALL NOT require all-history replay on a valid unchanged projection.

**Activation:** BASELINE. **Analysis:** §§6.2, 6.6. **TDD:** D05, D07, D09. **Tasks:** LF-T005, LF-T014, LF-T021, LF-T031. **Acceptance:** PB-02, PB-24, PB-26, PB-25.

### RP-003 — Compact graph and trigger counters

Hot graph state SHALL use bounded representations and incremental direct-parent/data/barrier counts; canonical identity and all trigger semantics SHALL remain unchanged.

**Activation:** BASELINE. **Analysis:** §§6.3, 8.1. **TDD:** D03, D05, D09. **Tasks:** LF-T013, LF-T018. **Acceptance:** PB-02, PB-05, PB-06.

### RP-004 — Per-output change propagation

The planner SHALL invalidate only the necessary declared closure and SHALL stop downstream propagation at equal eligible consumed ResultIds; check changes SHALL not automatically rerun unchanged producers.

**Activation:** BASELINE. **Analysis:** §§6.4, 12.4. **TDD:** D05, D11. **Tasks:** LF-T016, LF-T024. **Acceptance:** PB-03, PB-22, PB-25.

### RP-005 — Memoization cost accountability

Persisted pure-computation caches SHALL have versioned identity, invalidation and reconstruction contracts; optional fine-grained caches SHALL demonstrate inclusive savings before default enablement.

**Activation:** BASELINE. **Analysis:** §§6.4, 16. **TDD:** D03, D05. **Tasks:** LF-T013, LF-T014, LF-T016. **Acceptance:** PB-02, PB-04, PB-26.

### RP-006 — Mutable versus sealed environment profile

Environment reuse SHALL distinguish mutable revalidation from qualified immutable/version-bound captures; timestamp, lockfile or package-name equality alone SHALL NOT establish unchanged relevant bytes.

**Activation:** CAPABILITY. **Analysis:** §§7.2. **TDD:** D05, D10. **Tasks:** LF-T015, LF-T049. **Acceptance:** PB-04.

### RP-007 — Identity-preserving acceleration

Faster hashing, interning or serialization SHALL produce the existing exact domain-separated SHA-256/JCS identities and reject the same invalid inputs; a different identity scheme requires a versioned amendment.

**Activation:** BASELINE. **Analysis:** §§7.3. **TDD:** D03. **Tasks:** LF-T003, LF-T013. **Acceptance:** PB-04, PB-14, PB-21.

### RP-008 — Fully validated bounded mapping

Expansion SHALL validate complete uniqueness, cardinality and key limits before affected children dispatch, using bounded spooling/indexes and a paged live frontier.

**Activation:** BASELINE. **Analysis:** §§8.4. **TDD:** D05, D09. **Tasks:** LF-T017, LF-T019. **Acceptance:** PB-05.

### RP-009 — Explicit scheduling search cost

Admission SHALL preserve existing deterministic fairness and atomic multidimensional reservation; feasibility scanning SHALL be measured and bounded, not hidden as constant-time scheduling.

**Activation:** BASELINE. **Analysis:** §§8.2. **TDD:** D09. **Tasks:** LF-T018, LF-T019. **Acceptance:** PB-06.

### RP-010 — Preserved worker isolation

Fresh-worker startup SHALL remain visible in total costs. Worker pooling/fusion SHALL NOT be enabled by an optimization heuristic without the existing optional qualification and any needed semantic amendment.

**Activation:** BASELINE. **Analysis:** §§8.5. **TDD:** D08, D09. **Tasks:** LF-T006, LF-T008, LF-T050. **Acceptance:** PB-01, PB-19, PB-23.

### RP-011 — Durable independent-job yield

Yield with outstanding work SHALL require independently owned, durably identified and reconcilable jobs or passive continuations; uncertain submission SHALL never imply permission for duplicate launch.

**Activation:** CAPABILITY. **Analysis:** §§8.6, 15. **TDD:** D08, D09, D12. **Tasks:** LF-T006, LF-T021, LF-T022, LF-T023. **Acceptance:** PB-19.

### RP-012 — Storage-only OpenLineage integration

The observation boundary SHALL accept retained OpenLineage records through selected storage readers; Rustflow core SHALL NOT require or implement the superseded live lineage receiver or broker-consumer path.

**Activation:** BASELINE. **Analysis:** §§9.1. **TDD:** D01, D06, D16. **Tasks:** LF-T035, LF-T038. **Acceptance:** PB-07, PB-09, PB-23.

### RP-013 — Complete immutable observation publication

The reader SHALL ingest only objects or sealed batches whose complete identity/integrity can be established; tentative parsed output SHALL not become accepted evidence before source validation finishes.

**Activation:** BASELINE. **Analysis:** §§9.2, 9.4. **TDD:** D10, D15, D16. **Tasks:** LF-T007, LF-T035, LF-T036. **Acceptance:** PB-07, PB-10.

### RP-014 — Indexed discovery profile

The efficient replay profile SHALL define registered producers, immutable segments/manifests, publication ordering, retained head traversal and explicit generation closure/amendment; its request counts SHALL follow active heads and new links.

**Activation:** CAPABILITY. **Analysis:** §§9.2, 9.3. **TDD:** D07, D16. **Tasks:** LF-T031, LF-T035. **Acceptance:** PB-08, PB-11.

### RP-015 — Honest compatibility discovery

A generic file/object reader SHALL declare its discovery cut and completeness limits; it SHALL NOT use a last filename, event timestamp or unqualified LIST token as permanent proof that no late objects exist.

**Activation:** BASELINE. **Analysis:** §§9.1, 9.3. **TDD:** D16. **Tasks:** LF-T031, LF-T035. **Acceptance:** PB-08.

### RP-016 — Separate replay watermarks

Discovery, durable raw ingestion and derived projection SHALL have distinct watermarks; replay SHALL never advertise an applied or complete cut ahead of the corresponding durable facts.

**Activation:** BASELINE. **Analysis:** §§9.4. **TDD:** D07, D16. **Tasks:** LF-T005, LF-T035. **Acceptance:** PB-10, PB-26.

### RP-017 — Crash-atomic ingestion receipts

Physical-source receipts SHALL commit atomically with retained evidence or durable staged references; segment completion SHALL require every required record disposition, and interrupted ingestion SHALL safely replay.

**Activation:** BASELINE. **Analysis:** §§9.4. **TDD:** D07, D14, D16. **Tasks:** LF-T005, LF-T023, LF-T035. **Acceptance:** PB-10.

### RP-018 — Distinct object, event and content identities

Ingestion SHALL distinguish object-version receipt identity, qualified producer event identity and content digest. Conflicting payloads under one claimed event ID SHALL be retained as conflict, not overwritten or silently deduplicated.

**Activation:** BASELINE. **Analysis:** §§9.5. **TDD:** D03, D16. **Tasks:** LF-T003, LF-T035. **Acceptance:** PB-09, PB-10.

### RP-019 — Arrival-independent facet projection

Equal valid retained evidence sets SHALL produce equal versioned projections independent of delivery order; replacement facets lacking sufficient ordering SHALL remain uncertain, and conflicting terminal records SHALL not pick an arbitrary winner.

**Activation:** BASELINE. **Analysis:** §§9.6. **TDD:** D07, D16. **Tasks:** LF-T035, LF-T039. **Acceptance:** PB-09, PB-26.

### RP-020 — Bounded hostile observation parsing

Parsing SHALL enforce encoded/decoded bytes, nesting, record counts, facets, references and aggregate work before unbounded allocation; unknown optional facets remain bounded opaque data, never executable schemas or callbacks. Privacy-sensitive capture SHALL retain separate source and sanitized-payload identities and explicit replay limitations.

**Activation:** BASELINE. **Analysis:** §§9.4, 9.6, 13. **TDD:** D15, D16, D17. **Tasks:** LF-T035, LF-T036. **Acceptance:** PB-07, PB-16.

### RP-021 — Observation is not execution authority

Producer lineage, schemas and terminal reports SHALL NOT independently authorize native success, exact reuse or publication; qualified execution/result contracts remain required.

**Activation:** BASELINE. **Analysis:** §§9.6, 15.2. **TDD:** D05, D11, D12, D16. **Tasks:** LF-T016, LF-T022, LF-T024, LF-T035. **Acceptance:** PB-03, PB-09, PB-19.

### RP-022 — Read-only source lifecycle

Observation-store access SHALL require no source writes/deletes/acknowledgement objects; retention gaps SHALL be visible, and ingestion receipts/derived caches SHALL live in Rustflow-controlled state.

**Activation:** BASELINE. **Analysis:** §§9.2, 9.7, 12.5. **TDD:** D10, D14, D16. **Tasks:** LF-T027, LF-T035. **Acceptance:** PB-07, PB-18.

### RP-023 — Bounded count-byte-time batching

Producer-segment recommendations and reader/commit batches SHALL expose finite count, bytes and age limits with a prompt small-work path; latency and producer overhead SHALL be charged end to end.

**Activation:** BASELINE. **Analysis:** §§9.7, 10, 11.3. **TDD:** D07, D16, D17. **Tasks:** LF-T005, LF-T035, LF-T046. **Acceptance:** PB-11, PB-13, PB-23.

### RP-024 — Separate I/O and CPU budgets

Remote request concurrency, CPU jobs and local task admission SHALL have separate finite controls under one aggregate byte/resource authority; no unbounded futures or blocking-thread queues are permitted.

**Activation:** BASELINE. **Analysis:** §§10.3, 13. **TDD:** D09, D17. **Tasks:** LF-T019, LF-T035. **Acceptance:** PB-12, PB-16, PB-23.

### RP-025 — Version-bound storage reads

Selected remote adapters SHALL qualify full/range read, discovery, conditional identity and integrity semantics; redirects, changing objects and missing ranges SHALL fail explicitly rather than combine incompatible bytes.

**Activation:** CAPABILITY. **Analysis:** §§10.1, 10.4. **TDD:** D10, D12, D15. **Tasks:** LF-T015, LF-T022, LF-T036. **Acceptance:** PB-12.

### RP-026 — Finite retry and cancellation costs

Storage retries SHALL share finite total elapsed/request/byte limits, classify permanent failures, and retain actual costs; shutdown SHALL cancel or safely finish active I/O before releasing its reservations and guards.

**Activation:** BASELINE. **Analysis:** §§10.5. **TDD:** D08, D09, D17. **Tasks:** LF-T019, LF-T020, LF-T023. **Acceptance:** PB-12, PB-16, PB-23.

### RP-027 — Qualified cache reuse keys

Observation caches SHALL bind source identity/version and parser/projection version; ETags SHALL be treated as opaque version evidence unless a qualified contract says otherwise, never as universal content digests.

**Activation:** BASELINE. **Analysis:** §§9.5, 10.6. **TDD:** D03, D05, D16. **Tasks:** LF-T003, LF-T015, LF-T035. **Acceptance:** PB-04, PB-08, PB-12, PB-26.

### RP-028 — Measured metadata query shapes

Hot metadata queries SHALL use fixed prepared statements and explicit indexes with bounded key/range reads; whole-history scans, OFFSET paging and write amplification SHALL be visible in qualification.

**Activation:** BASELINE. **Analysis:** §§11.2. **TDD:** D07, D16. **Tasks:** LF-T005, LF-T031, LF-T038. **Acceptance:** PB-02, PB-13, PB-17.

### RP-029 — Durability-equivalent group commit

Compatible facts MAY share a finite transaction, but every dependent permission, accepted result and acknowledgement SHALL wait for its required durable commit; transaction batching SHALL not weaken FULL or physical content ordering.

**Activation:** BASELINE. **Analysis:** §§11.3. **TDD:** D07, D08, D10. **Tasks:** LF-T005, LF-T006, LF-T007. **Acceptance:** PB-10, PB-13.

### RP-030 — Lifecycle-accounted maintenance

Benchmarks SHALL include connection close/checkpoint and mandatory cleanup. Ordinary wake paths SHALL NOT perform unconditional full VACUUM, full GC or full projection rebuild; deferred maintenance SHALL have bounded explicit debt.

**Activation:** BASELINE. **Analysis:** §§11.4, 11.5, 12.5. **TDD:** D07, D10, D14, D17. **Tasks:** LF-T026, LF-T033, LF-T046. **Acceptance:** PB-13, PB-18, PB-23, PB-24.

### RP-031 — Final-byte artifact verification

Artifact transport SHALL use bounded buffers/references; skipping a final reread SHALL require qualified final-byte immutability after writer quiescence, not a worker digest or mutable hardlink shortcut.

**Activation:** BASELINE. **Analysis:** §§12.1, 12.2. **TDD:** D05, D10. **Tasks:** LF-T007, LF-T015. **Acceptance:** PB-14.

### RP-032 — Explicit sparse result-map format decision

A persistent canonical map-root identity SHALL require a versioned format/identity decision, construction-order equivalence and compatibility tests; the existing full-map digest SHALL not be silently changed for speed.

**Activation:** CONDITIONAL_AMENDMENT. **Analysis:** §§12.3. **TDD:** D03, D11, D14. **Tasks:** LF-T013, LF-T024, LF-T025, LF-T034. **Acceptance:** PB-15.

### RP-033 — Shared aggregate capacity

One resolved profile SHALL account for parsing, buffers, network, DB caches, hashes, logs, graph/frontier, scratch and children; reservations SHALL precede allocation and distinguish accounted bytes from measured RSS.

**Activation:** BASELINE. **Analysis:** §§13.1, 13.3. **TDD:** D09, D17. **Tasks:** LF-T019, LF-T043. **Acceptance:** PB-05, PB-12, PB-16, PB-23.

### RP-034 — Bounded resource adaptation

Automatic tuning SHALL remain within approved caps, use coarse retained observations and hysteresis, and preserve deterministic logical policy; a small inline path SHALL avoid paying parallel setup for insufficient work.

**Activation:** CAPABILITY. **Analysis:** §§8.3, 13.5. **TDD:** D09, D17. **Tasks:** LF-T019, LF-T043, LF-T046. **Acceptance:** PB-06, PB-12, PB-21.

### RP-035 — Portable hardware fallbacks

Every shipped optimized build/path SHALL run correctly on its declared minimum ISA and OS profile, with tested accelerated/fallback equivalence; physical core counts SHALL not override effective affinity or quota constraints.

**Activation:** BASELINE. **Analysis:** §§13.2, 13.4, 17.1. **TDD:** D02, D09, D20. **Tasks:** LF-T002, LF-T043. **Acceptance:** PB-16, PB-21.

### RP-036 — Bounded essential evidence and views

Essential reasons, integrity checks and redaction SHALL remain enabled; logs and UI projections SHALL use bounded streaming/pagination with visible optional loss, never an implicit whole-history transfer.

**Activation:** BASELINE. **Analysis:** §§14.1, 14.2. **TDD:** D15, D16. **Tasks:** LF-T035, LF-T037, LF-T038. **Acceptance:** PB-17, PB-23.

### RP-037 — Continuation checkpoint versus restore

Portable resume SHALL use an explicitly qualified authoritative checkpoint preserving workflow identity while acquiring a new fenced owner; D14 backup restore SHALL remain a new inactive incarnation without inherited permissions.

**Activation:** CONDITIONAL_AMENDMENT. **Analysis:** §§15.2, 15.3. **TDD:** D07, D08, D14. **Tasks:** LF-T023, LF-T031, LF-T033. **Acceptance:** PB-20.

### RP-038 — Portable persistence break-even gate

A portable state profile SHALL measure total snapshots, deltas, replay and compaction and compare a transactional alternative; object-head CAS alone SHALL NOT establish external-effect fencing or multi-object transactions.

**Activation:** CAPABILITY. **Analysis:** §§15.4, 15.5. **TDD:** D07, D12, D14. **Tasks:** LF-T005, LF-T022, LF-T023, LF-T033. **Acceptance:** PB-20.

### RP-039 — Profile-bound package optimization

PGO, LTO, allocators and dependency features SHALL be selected from held-out latency/RSS/package measurements with source/build identity, license inventory and portable install tests.

**Activation:** CAPABILITY. **Analysis:** §§14.3. **TDD:** D02, D20. **Tasks:** LF-T002, LF-T042, LF-T045. **Acceptance:** PB-01, PB-21.

### RP-040 — Full-cost preregistered measurement

Performance confirmation SHALL retain equivalent guarantees, raw trials, all failures, cold/warm/process state, inclusive producer/helper/preparation/cleanup costs, uncertainty and approved stopping/multiplicity rules.

**Activation:** BASELINE. **Analysis:** §§17. **TDD:** D17, D18, D19. **Tasks:** LF-T044, LF-T046, LF-T047. **Acceptance:** PB-01, PB-22, PB-23.

### RP-041 — Optimization removal criterion

Every complex optional optimization SHALL name a measured bottleneck, beneficiaries, overhead/regression envelope, qualification cost and disable/removal criterion; benefit outside that scope SHALL not justify default enablement.

**Activation:** BASELINE. **Analysis:** §§16. **TDD:** D02, D17, D21. **Tasks:** LF-T002, LF-T046, LF-T047. **Acceptance:** PB-21, PB-23.

### RP-042 — Capability-specific support evidence

Local correctness SHALL not depend on remote adapters; each required hardware/OS/store capability SHALL receive relevant real boundary tests, and a fast reference-machine result SHALL not be extrapolated to every supported host.

**Activation:** BASELINE. **Analysis:** §§17.1. **TDD:** D18, D19, D20. **Tasks:** LF-T039, LF-T043, LF-T047, LF-T048. **Acceptance:** PB-01, PB-12, PB-16, PB-19, PB-20, PB-21.

### RP-043 — Bounded work with eventual progress

Every finite invocation SHALL persist unfinished ingestion/reconciliation work and an explicit next-work summary. Bounded source/task scheduling SHALL prevent a large backlog from indefinitely starving independent eligible work.

**Activation:** BASELINE. **Analysis:** §§9.4, 15.6. **TDD:** D09, D14, D16. **Tasks:** LF-T019, LF-T021, LF-T031, LF-T035. **Acceptance:** PB-24.

### RP-044 — Versioned rebuildable projections

Derived caches and observation projections SHALL bind raw input cut and projector/schema version; rebuild SHALL be bounded and cannot mutate raw source history or imply successful native execution.

**Activation:** BASELINE. **Analysis:** §§6.2, 9.4, 9.6. **TDD:** D03, D07, D16. **Tasks:** LF-T003, LF-T005, LF-T035. **Acceptance:** PB-26.

## 20. Dependency-ordered implementation sequence

These eight performance work packages extend the existing ledger rather than replacing its 52 tasks. They name proposed implementation surfaces, not inspected product files. All start **not implemented / qualification NOT_RUN**. Import their tasks into the actual `todo.md` only after inspecting the target repository. Follow the source red-test → observed failure → minimal implementation → regression → actual physical qualification cycle, retaining concise evidence and a reviewable Git checkpoint.

### PF-T01 — Baseline, counters and tiny offline path

**Predecessor:** LF-T001/LF-T002 and relevant LF-T003–008 behavior. **Surface:** existing `crates/flow-cli/src/commands/`, `xtask/src/`, `benchmarks/`, approved `profiles/`, and `docs/decisions/`. Import the supersession map, isolate help/version initialization and add minimally intrusive counters for operations, bytes and costs. Define counters once; do not add an independently authoritative performance database.

**First failing oracles:** PB-01 detects unwanted workspace/Python/network initialization; PB-23 detects omitted shutdown/helper cost. **Exit:** native help and the two-task offline path operate with unchanged semantics and source-bound measurement fixtures. No release performance claim before the approved protocol exists. Keep B02 numeric defaults unresolved rather than implementing test values as defaults.

### PF-T02 — Persistent frontier and honest reuse

**Predecessor:** PF-T01 plus LF-T013–019, LF-T028–031 as applicable. **Surface:** `crates/flow-core/src/plan/`, `crates/flow-core/src/reduce/`, `crates/flow-store/src/` query/index modules and runtime capture/environment modules. Implement compact graph state, durable active summaries, per-output/check invalidation and exact mutable/sealed environment distinctions behind existing model/store interfaces.

**First failing oracles:** PB-02 grows unrelated history; PB-03 changes only diagnostic/check identity; PB-04 changes bytes under unchanged labels; PB-05 inserts the last duplicate mapped key; PB-25 tests temporal boundaries. **Exit:** reference decisions agree and measured work follows the affected frontier under declared assumptions. Persisted index format/cut invalidation is tested. A Salsa experiment is not a prerequisite.

### PF-T03 — Local storage-only observation replay

**Predecessor:** PF-T01, existing durable-store and hostile-parser behavior. **Surface:** proposed `crates/flow-model/src/observations.rs`, `crates/flow-runtime/src/observation_sources/`, `crates/flow-store/src/observations/`, and versioned observation profile/schema fixtures. Implement bounded filesystem discovery, immutable reads, raw evidence/receipt transactions and deterministic projections. Keep native control IPC unchanged.

**First failing oracles:** PB-07 partial/hostile local objects, PB-09 unordered/conflicting facets, PB-10 each crash/watermark boundary and PB-26 projector version/corruption. **Exit:** replay after a stopped producer and a fresh coordinator process works without a listener, broker or external service; source files remain byte-identical; native success is not inferred from events.

### PF-T04 — Indexed publication and bounded liveness

**Predecessor:** PF-T03. **Surface:** observation source profile definitions, manifest/producer-registry readers, example producer-conformance tooling outside the native authority, and pending-work summaries in existing runtime/store. Implement optional registered heads, bounded immutable segments, seals/amendments and receipts. Support generic file producers with explicit completeness cost.

**First failing oracles:** PB-08 late earlier-sorting names/new generations, PB-11 sparse/burst batches and PB-24 backlog fairness. **Exit:** efficient profile discovery follows the P05 assumptions and actual request counters; missing links block completeness; bounded work resumes without starving unrelated eligible jobs. Producer conformance is separately labeled and does not require a Rustflow-specific processing engine.

### PF-T05 — Qualified remote reader with shared budgets

**Predecessor:** PF-T04 and selected remote capability approval. **Surface:** provider-specific implementation under `observation_sources/`, reusable bounded I/O admission within existing runtime, source URI/credential scope validation, and remote qualification fixtures. Prefer the generic `object_store` candidate behind a narrow interface when its actual feature/footprint meets requirements; retain the native local reader independently.

**First failing oracles:** PB-12 read-version changes, retries and latency; PB-16 aggregate memory and decoded-byte limits; PB-22 all-miss/reuse accounting; PB-23 full producer/consumer cost. **Exit:** real selected provider contract passes and local distributions remain usable without cloud credentials/network. Other S3-compatible providers are not implicitly qualified.

### PF-T06 — Durable metadata and artifact economy

**Predecessor:** the relevant original LF-T005/007/024–027/033 plus PF-T01 counters. This work may proceed independently of remote adapters. **Surface:** existing SQLite transaction/query modules, artifact installer, candidate map representation and operations/GC. Add prepared statements/hot indexes, bounded compatible group commits and maintenance debt; profile final-byte verification.

**First failing oracles:** PB-13 last-close and lost-ACK boundaries, PB-14 final writer mutation, PB-15 full-map update amplification and PB-18 pinned-reader/backup closure. **Exit:** savings retain exact durability, content and freshness contracts. A canonical persistent-map identity is a separately reviewed optional branch, not required to finish the safe baseline slice.

### PF-T07 — Independent-job yield and portable continuation profile

**Predecessor:** PF-T02, the external-effect/supervision originals LF-T021–023, and explicit lifecycle amendments PA-05/PA-06. **Surface:** existing external adapter capability/reconciliation interfaces, finite invocation/resume command, control checkpoint profile and metadata ownership. Implement same-host independent jobs first; portable persistence follows its own selected backend decision.

**First failing oracles:** PB-19 lost submission response and absent coordinator; PB-20 loss before/after shared durable intent and head publication, concurrent owners and inert-restore rejection. **Exit:** logical continuation retains required history and permission barriers across fresh instances; unsupported fencing remains blocked. There is no promise to implement Lambda APIs merely because the lifecycle can be hosted in a function.

### PF-T08 — Optional accelerators and release qualification

**Predecessor:** stable prior relevant slices, LF-T043/LF-T044 profile approval and LF-T046 calibrated harness. **Surface:** target/build flags, qualified parser/hash/allocator alternatives, bounded tuning hints and benchmark analysis. Investigate one variable at a time; use PF-T01 baseline and held-out workloads. Add ordinary performance confirmation through LF-T047 and nonwaiving release through LF-T048.

**First failing oracles:** PB-21 unsupported ISA or changed parser output; PB-23 observer/regression accounting. **Exit:** only measured-beneficial, qualified options ship; removed or losing options retain short disposition evidence. No native SQL optimizer, universal data engine, live lineage service, or private upstream framework dependency appears as an optimization prerequisite.

### Stop and simplify rules

Stop the affected optimization when it requires weakened durability, skipped input verification, loss of essential facts, unbounded memory, unqualified CPU instructions, changed control semantics, unsafe executor detachment, or an undocumented state-format change. Stop a provider profile when it cannot deliver the needed immutable/read/version/fencing contract. Continue clearly independent local work rather than converting a remote-profile failure into a whole-project block.

When a sophisticated cache, framework or allocator does not exceed its prespecified benefit margin, remove it or retain it as an explicitly experimental profile. When checkpointing becomes a miniature distributed database, compare an actual shared transactional alternative. When metadata remains a negligible fraction of total workflow cost, prioritize avoiding task execution and remote requests over nanosecond scheduler refinements.

## 21. Evidence, limitations and final recommendation

### 21.1 Evidence produced by this research

The report is grounded in the supplied final TRS/TDD and later operator directions, plus the 41 primary-source observations in Appendix B. The package preserves a review index for all 236 original requirement rows and all 78 profile clauses. The generated indexes retain original wording, status and pass criteria; they are not replacement specifications or product PASS records.

The accompanying Python tools check document/registry consistency, source-snapshot integrity and small **synthetic mathematical/reference models**. They are not Rustflow code, and their timings are not hardware benchmarks. They illustrate counterexamples and algebraic claims under the model assumptions; they do not mechanically verify every proof or establish real storage, process, cloud, compiler or security behavior. Actual executed results are recorded separately in `validation/VALIDATION_REPORT.md` and JSON/text outputs.

No product repository, runtime build, remote provider trial, real-user workload trace or approved complete hardware matrix was supplied. Accordingly every PB case and every runtime qualification remains NOT_RUN. No independent external reviewer is claimed. The final source lock, legal inventory, platform minimums, operational defaults and exact confirmation protocol still require their existing implementation/release decisions.

### 21.2 Research limits that matter to implementation

The uv and ty review inspects documented mechanisms and selected current source files, not every optimization or historical commit. DuckDB's 2.0 material is an explicitly identified preview; changes to its API or release status cannot be treated as Rustflow qualification. Broad source analogies do not establish comparative speed.

The proofs are conditional. Safe sparse reuse assumes complete enough dependency/version contracts. Efficient late-event discovery assumes a conforming producer index and closure protocol. Bounded-reservation mathematics covers accounted resources, not undocumented allocations. Replay convergence preserves uncertainty rather than inventing a total order. Portable object-state publication still needs a separate effect/ownership protocol. Each violated assumption has a conservative fallback, qualification failure or explicit unsupported profile—not a silent approximate guarantee.

A fully arbitrary external event directory cannot simultaneously offer complete arbitrary-late discovery, no writer/index contract and bounded history-independent scanning. A fully mutable untracked environment cannot simultaneously offer exact unchanged-byte assurance and zero verification work. These are central design trade-offs, not deficiencies that a faster language removes.

### 21.3 Recommended implementation order and acceptance standard

Adopt persistent frontier/indexes, storage-only observation replay, optional indexed producer publication, bounded streaming/batching, a unified resource authority and prepared durable metadata operations first. Keep the local profile as the reference behavior. Add remote readers through the same contracts. Introduce independent-job yield and portable authoritative continuation through explicit lifecycle/backend profiles. Preserve simple mutable-environment verification and full-map identity until stronger, qualified alternatives justify their complexity.

The strongest useful performance claim is not “Rustflow is maximally fast.” It is:

> **For each qualified workload and hardware profile, Rustflow avoids provably unnecessary work, bounds admitted resources, performs only the required durability and verification work, and demonstrates that every additional optimization earns its total cost without weakening semantics.**

That is a precise, maintainable standard capable of supporting the ambitious targets already chosen.

## Appendix A. Source identities and supplied baseline

The original artifacts remain unchanged. The following SHA-256 identities bind the inspected archived inputs. Selected exact baseline files are included under `reference_baseline/` for offline traceability; they are historical snapshots, not a live replacement TDD. `validation/input_identity.json` records actual current file hashes and snapshot mappings.

| Input | SHA-256 |
|---|---|
| Original TDD | `47c8a37d94ee800145efd937368f29642f0f8424276101a912eccb19a93e0a19` |
| Final TRS | `50ad2fdce5398e260239c8f3ec36169ceac70a55fa2a18780029520b794a0c8c` |
| Final architecture | `727d954d8afd293ec2119e377fcf4c87eede482701df2c2550ea3f3fc1c94e7e` |
| Operator decision addendum | `19cc540cde22c42d54fbbdfa8c3aa3d204066e8c8d67a3887ba5b7d592a30808` |

The original task/status and addendum snapshots contain historically superseded decisions. In particular, their live OpenLineage receiver plan is **not** the direction adopted here. The later conversation establishes storage-replay-only observation ingestion and motivates separate independent-job/portable-state profiles. No source copy has been edited to conceal that history.

## Appendix B. Primary-source research register

All entries were inspected during this research session (October 15 local / October 16 UTC, 2026). URLs using `main`, `latest` or `current` are mutable observations, not pinned dependency artifacts. Before incorporation, retain the actual selected source/build revision and rerun the affected qualification. No source is included as copied full article content.

**[S01] uv cache policy.** Documentation. https://docs.astral.sh/uv/concepts/cache/

Scope: Cache identities, invalidation, cache placement and measured reuse trade-offs; not exact immutable-byte assurance for arbitrary environments.

**[S02] uv resolver internals.** Documentation. https://docs.astral.sh/uv/reference/internals/resolver/

Scope: Reuse prior resolutions and coordinate metadata retrieval; do not import dependency-solving complexity into orchestration.

**[S03] uv archive identity implementation.** Selected source file; mutable main. https://raw.githubusercontent.com/astral-sh/uv/main/crates/uv-cache/src/archive.rs

Scope: Content-addressed archive identity and compatibility representation; caller identity contract remains significant.

**[S04] uv cache publication implementation.** Selected source file; mutable main. https://raw.githubusercontent.com/astral-sh/uv/main/crates/uv-cache/src/lib.rs

Scope: Staging/publication and indexed cache reuse; not a complete audit of its filesystem correctness.

**[S05] uv concurrency settings.** Documentation. https://docs.astral.sh/uv/reference/settings/

Scope: Separate workload concurrency controls; do not copy defaults into Rustflow.

**[S06] uv internal API boundary.** Documentation. https://docs.astral.sh/uv/reference/internals/

Scope: Internal Rust interfaces are not a stable embedding contract; use supported CLI boundary.

**[S07] ty announcement and incremental design.** Maintainer technical article. https://astral.sh/blog/ty

Scope: Fine-grained incremental checking; external performance ratios are not Rustflow evidence.

**[S08] ty inference query boundaries.** Selected source file; mutable main. https://raw.githubusercontent.com/astral-sh/ruff/main/crates/ty_python_semantic/src/types/infer.rs

Scope: Tracked inference boundaries and dependency scope; selective reuse rather than caching every operation.

**[S09] Salsa algorithm.** Project algorithm documentation. https://salsa-rs.github.io/salsa/reference/algorithm.html

Scope: Validation/backdating and revisions; Salsa durability classification is not disk durability.

**[S10] ty internal crate status.** Selected source file; mutable main. https://raw.githubusercontent.com/astral-sh/ruff/main/crates/ty_python_semantic/README.md

Scope: Internal implementation status; no stable library dependency assumption.

**[S11] DuckDB 2.0 preview.** Maintainer preview article. https://duckdb.org/2026/08/17/duckdb-20-highlights

Scope: Preview feature context; not qualified stable dependency or transferable benchmark claim.

**[S12] DuckDB asynchronous I/O design.** Maintainer technical article. https://duckdb.org/2026/07/31/asynchronous-io

Scope: I/O and compute concurrency separation, bounded read-ahead and memory-sensitive execution.

**[S13] DuckDB recursive CTE execution.** Maintainer technical article. https://duckdb.org/2026/08/25/how-duckdb-runs-recursive-ctes-faster

Scope: Retain invariant state and choose execution granularity around changing frontiers.

**[S14] DuckDB memory management.** Maintainer technical article. https://duckdb.org/2024/07/09/memory-management

Scope: Streaming, memory management and spill trade-offs; no automatic Rustflow RSS guarantee.

**[S15] DuckDB vector representation.** Documentation. https://duckdb.org/docs/current/internals/vector

Scope: Batched representations and avoiding per-value execution overhead.

**[S16] DuckDB 1.3 external file cache.** Release technical article. https://duckdb.org/2025/05/21/announcing-duckdb-130

Scope: Retained external data and metadata reduce repeated reads; cache scope/identity still matters.

**[S17] SQLite WAL.** Official documentation. https://sqlite.org/wal.html

Scope: One writer, same-host restrictions, checkpoint/last-close behavior and linked-build defect qualification.

**[S18] SQLite query planner.** Official documentation. https://sqlite.org/queryplanner.html

Scope: Index and query-shape reasoning; real query plans and costs still need inspection.

**[S19] SQLite WITHOUT ROWID.** Official documentation. https://sqlite.org/withoutrowid.html

Scope: Storage/index trade-off for selected table shapes, not universal table policy.

**[S20] SQLite PRAGMA semantics.** Official documentation. https://www.sqlite.org/pragma.html

Scope: Verify returned settings; FULL durability and cache/checkpoint/data_version limitations.

**[S21] S3 performance guidelines.** Official documentation. https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html

Scope: Connection reuse, parallel access and transfer tuning; profile-dependent constants.

**[S22] S3 ListObjectsV2.** Official API documentation. https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html

Scope: Pagination, ordering and continuation-token semantics; not an append-only change log.

**[S23] S3 performance design patterns.** Official documentation. https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html

Scope: Concurrency, retries and request patterns; no copied universal retry policy.

**[S24] S3 object metadata.** Official documentation. https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html

Scope: ETag is not a universal byte digest; identity and integrity need qualified treatment.

**[S25] S3 conditional writes.** Official documentation. https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html

Scope: Per-object preconditions useful for CAS; no multi-object/external-effect transaction guarantee.

**[S26] Lambda execution-environment lifecycle.** Official documentation. https://docs.aws.amazon.com/lambda/latest/dg/lambda-runtime-environment.html

Scope: Local environment reuse is not a durable cross-invocation control-state guarantee.

**[S27] OpenLineage object model.** Specification documentation. https://openlineage.io/docs/spec/object-model/

Scope: Job/run/dataset observations and facets; not native execution authority.

**[S28] OpenLineage facet semantics.** Specification documentation. https://openlineage.io/docs/spec/facets/

Scope: Facet replacement and extensions; do not recursively merge arbitrary updates.

**[S29] OpenLineage Python transports.** Client documentation. https://openlineage.io/docs/client/python/configuration/

Scope: File/remote-filesystem options and limitations; producer durability is separately qualified.

**[S30] OpenLineage event schema.** Specification source; mutable main. https://raw.githubusercontent.com/OpenLineage/OpenLineage/main/spec/OpenLineage.json

Scope: Actual record requirements and optional fields; no universal source-order/event-ID guarantee assumed.

**[S31] object_store ObjectStore interface.** Crate API documentation. https://docs.rs/object_store/latest/object_store/trait.ObjectStore.html

Scope: Candidate bounded storage adapter primitives; exact version/features/provider contracts unqualified.

**[S32] object_store retry configuration.** Crate API documentation. https://docs.rs/object_store/latest/object_store/struct.RetryConfig.html

Scope: Retry behavior must join Rustflow total budgets rather than multiply them.

**[S33] Rust effective parallelism estimate.** Language/library documentation. https://doc.rust-lang.org/std/thread/fn.available_parallelism.html

Scope: Approximate capacity and limitations; avoid hot-loop recomputation and physical-core assumptions.

**[S34] Tokio blocking work.** Crate API documentation. https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html

Scope: Bound CPU work and account for inability to abort already-running blocking tasks.

**[S35] Rust profile-guided optimization.** Compiler documentation. https://doc.rust-lang.org/rustc/profile-guided-optimization.html

Scope: Instrument/train/profile-use workflow; held-out qualification still required.

**[S36] Rust code-generation options.** Compiler documentation. https://doc.rust-lang.org/rustc/codegen-options/index.html

Scope: Target features and optimization trade-offs; no host-native portable release assumption.

**[S37] Cargo profiles.** Build-tool documentation. https://doc.rust-lang.org/cargo/reference/profiles.html

Scope: LTO, code generation, debug and optimization policy configuration.

**[S38] RustCrypto SHA-2 implementation.** Crate API documentation. https://docs.rs/sha2/latest/sha2/

Scope: Candidate accelerated identity-preserving hashing with portable behavior qualification.

**[S39] Rust HashMap.** Library documentation. https://doc.rust-lang.org/std/collections/struct.HashMap.html

Scope: Hashing/security/iteration considerations; canonical serialization must sort independently.

**[S40] Aho–Corasick implementation.** Crate API documentation. https://docs.rs/aho-corasick/latest/aho_corasick/

Scope: Candidate multi-literal matcher; construction/memory/output costs and semantics require tests.

**[S41] S3 consistency model.** Official documentation. https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html

Scope: Successful object operations have documented consistency; multiple requests are not a common snapshot.

## Appendix C. Reproduction and package map

Read `RUSTFLOW_PERFORMANCE_DESIGN.md` or its offline HTML rendering for the complete design. The Markdown is the content authority for this supplement. Companion registries: `performance_requirements.csv` (44 proposed requirements), `benchmark_catalog.csv` (26 planned product scenarios), `requirement_review.csv` (236 exact source rows plus performance mappings), `profile_clause_review.csv` (78 exact source clauses), and `research_sources.csv` (41 primary-source observations). `reference_baseline/` contains exact historical snapshots; `validation/` contains scripts, source identities and actual check results.

Run the synthetic tests and document consistency checks from the extracted package root:

```bash
python3 validation/synthetic_model_checks.py
python3 validation/validate_package.py
```

These commands validate this research package and bounded reference models only. Product commands, benchmark fixtures, Rust source modules and cloud adapters described in the report remain implementation work. The ZIP checksum and file manifest establish delivered-byte integrity, not authenticity, runtime correctness or performance.
