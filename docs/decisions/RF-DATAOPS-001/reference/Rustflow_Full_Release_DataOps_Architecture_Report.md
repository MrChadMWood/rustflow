# Rustflow: full-release DataOps architecture
## Adversarial research, engineering decisions, implementation changes, and qualification plan

**Research date:** 18 October 2026, America/Los_Angeles.  
**Scope:** The full intended release—not a minimum viable product, an intentionally restricted first version, or a promise to add the essential semantics later.  
**Status:** Proposed engineering design and research report. The original project archive is unchanged. No Rustflow product implementation or provider integration was tested by this report.  
**Baseline:** LOCALFLOW-TDD 1.1-review-final, 16 October 2026, its retained TRS/architecture/performance authorities, and the supplied Dagster capability analysis. Source identifiers appear in §20.

## Executive decision

Rustflow should become a **data-aware orchestration engine with one planning, execution, evidence, and publication model**. Tasks express work. Assets identify enduring data products. Neither should subsume the other. Both authoring styles should lower into the existing native engine; neither should establish a second scheduler or a second mutable definition of truth.

The full release should support the established workload patterns behind Airflow and Dagster: composable event/time automation, dynamic and multidimensional partitions, graph-backed and multi-output assets, dynamic task mapping, branching and joins, durable setup/teardown, independently scheduled checks, contracts, historical repair, delegated dbt execution, independent remote jobs, understandable operational inspection, and deliberate resource controls. These should be supported through shipped primitives and provider packages, not exercises in writing custom orchestration infrastructure.

The critical engineering changes are not merely new decorators. They are:

1. Stable asset identity and exact data-version bindings over the existing result/evidence system.
2. A complete but bounded partition and policy algebra, with explicit temporal and event-correlation semantics.
3. Asset-aware partial publication and release groups through the existing single acceptance authority.
4. A versioned, structurally shared publication representation so small updates do not rewrite the entire catalog.
5. Qualified provider contracts that separate job execution, data identification, validation, and physical publication.
6. A coherent authoring and inspection experience that hides internal bookkeeping without hiding consequential choices.
7. Full-release qualification against workload journeys, failure injection, differential correctness oracles, usability tasks, and the existing performance budgets.

“Finite” must continue to describe Rustflow invocation lifetime, not pretend that unattended progress occurs without an observer. Recurring automation needs an external wake source. Independently running jobs need a provider that owns their lifetime. Optional portable operation needs genuinely shared authoritative state before dispatch—not a local database uploaded when the command exits.

### A correction to the previous assessment

D11 already permits independently partial publication when its selection/policy is explicit. The baseline is not inherently limited to publishing every product in a workspace together. Its strong property is **one atomic accepted-snapshot transition**. Preserve that property and add precise asset/release semantics within it. Separate mutable per-asset heads are unnecessary. [B1, D11]

Also, the supplied technical baseline identifies itself as `NOT_IMPLEMENTED_IN_SUPPLIED_MATERIAL`. It does not establish current implementation progress in another session or repository. Recommendations below are changes to this inspected design, not a claim that particular product modules have already been changed. [B1, D00]

---

## 1. What this assignment actually requires

The engineering problem is to define a coherent full-release product, not to maximize the number of features copied from another orchestrator.

A successful design must let an engineer answer ordinary questions directly: Which data product do I need? Which dates or customers are affected? Can I trust its current version? Why did this run? Why did it not run? Can I recompute only the necessary work? Can I validate an existing table without rebuilding it? Can I submit a remote job, exit, and safely continue later? What will become visible if a check fails? Can I understand all of this without learning the storage ledger?

The corresponding constraints are equally important: no mandatory Rustflow server or external database for local use; one mutation authority per workspace; native planning and scheduling; optional task/asset authoring; passive validated configuration; immutable managed results; positive acceptance evidence; conservative reuse; explainable uncertainty; bounded resource use; and no accidental loss of the original task-oriented capabilities. [B1, D01–D05, D09–D13]

### Research method and evidentiary boundaries

This report used four forms of evidence:

- **Baseline inspection:** The supplied TDD, controlling documents, section contracts, schema/qualification inventory, and approved performance directions.
- **Primary-source comparison:** Official Airflow, Dagster, dbt, OpenLineage, database, storage, and provider documentation. Their examples establish relevant workload patterns; they do not establish Rustflow implementation correctness.
- **Adversarial design analysis:** Counterexamples involving publication, event correlation, source identity, mutable outputs, resource ownership, policy recursion, and recovery.
- **Bounded executable models:** Fifteen independent Python reference tests, including exhaustive small truth-state cases and 4,650 window-invalidation comparisons. These are supplied separately and are not native runtime, filesystem durability, provider, or performance tests.

The documentation reviewed included Airflow pages labeled 3.3.2 and Dagster pages labeled 1.13.26. These are the documentation versions observed during research, not claims about an installed environment. Follow-up implementation must pin exact engine, SDK, provider, and artifact-schema versions independently.

### Full release does not mean unbounded scope

A complete orchestration model does not imply implementing every provider ever shipped by Airflow, every proprietary team feature of Dagster+, a streaming execution engine, a universal SQL optimizer, or a new distributed scheduler. Those remain different products or integration surfaces.

Conversely, calling something an “optional component” must not become a way to defer necessary semantics. Asset authoring can be optional to use while fully supported at release. The browser can be optional to start while remaining a required delivered inspection capability. Provider packages can be separately installed while being released, documented, and qualified as part of the supported product. [B1, D00–D01]

## 2. The full-release workload contract

The following matrix defines recommended release coverage. All rows are acceptance obligations for the proposed scope; the dependency order in §18 does not turn later rows into a future-release backlog. Source references identify established patterns or relevant constraints, not claims that either comparison product has exactly the proposed guarantees.

| ID | Workload an engineer must express | Required native support | Release witness |
|---|---|---|---|
| W01 | Ordinary task DAG with no assets | Existing task, value, effect, retry, and execution contracts | Existing task-only corpus remains semantically identical |
| W02 | Data products with no hand-written task DAG | Asset declarations compile to producer tasks/graphs | Asset-only and equivalent explicit graph have equivalent plans |
| W03 | Several steps produce one asset; one step produces several assets | Producer graph, output bindings, explicit subset capability | Partial selection accounts for the actual execution/output footprint [R01] |
| W04 | SQL/dbt products mixed with preparation and notifications | Delegated execution groups and ordinary lifecycle/effect tasks | No duplicate model declarations or process per dbt model [R02, R03] |
| W05 | Data produced outside Rustflow | External identity, observation, checks, qualified version reference | Validation works without claiming ownership of production |
| W06 | Views, aliases, and nonmaterialized definitions | Virtual asset definitions and dependency resolution | No invented stored result or false snapshot promise |
| W07 | Day × tenant × region, with changing tenant populations | Typed sparse multidimensional partition domains | No implicit Cartesian enumeration; history pins membership [R04] |
| W08 | Hour-to-day rollups, trailing windows, calendars, cumulative state | Composable mappings, predecessor dependencies, inverse impact | Late correction changes exactly the supported dependency closure [R05] |
| W09 | Variable files/chunks; map, filter, zip, product, reduce | Sealed keyed expansion, nested bounded templates, explicit collection order | Duplicate late key cannot race already-launched conflicting children [R06] |
| W10 | Branches, failure handlers, early joins, setup/cleanup | Complete named trigger library and durable resource scopes | Cleanup survives coordinator restart and does not mask failed production [R07, R08] |
| W11 | Run when A and B arrive for the same business period | Correlated event conditions plus readiness checks | Yesterday's A cannot satisfy today's correlated join [R09] |
| W12 | Run on time, on data change, or after both conditions | Distinct trigger and readiness semantics, composable policies | OR-trigger behavior cannot silently become AND-readiness [R10, R11] |
| W13 | Debounce bursts, wait for completeness, throttle retries | Durable temporal state, coalescing, finite demand budgets | Persistent predicates cannot create unbounded fresh attempts [R12] |
| W14 | Independent or cross-product validation | Version-bound multi-subject check evidence and contracts | Missing/errored required evidence never passes acceptance [R13] |
| W15 | Freshness, late arrivals, empty-but-valid partitions | Source event-time, completeness, observation and evaluation clocks | A recent run does not substitute for complete fresh data |
| W16 | Historical rebuild, repair, restatement, effective-date change | Durable campaigns, code/input policy, batching, pause/cancel | Resume preserves targets; repair explicitly changes them [R14, R15] |
| W17 | Submit remote job, exit, reconcile, cancel | Durable job intent, provider handle, reservations and uncertainty | Lost submit response cannot cause unqualified duplicate execution [R16] |
| W18 | Validate before making new data visible | Staged versions, release manifests, qualified publisher | Failed candidate cannot replace the previous retained release [R17] |
| W19 | Incremental reuse and code promotion | Per-output identity, environment closure, compatibility and policy checks | Check-only change revalidates without unnecessary transformation |
| W20 | Operational diagnosis and targeted repair | Asset/task views, lineage, coverage, explanations and metrics | Incident can be resolved without reading raw ledger rows |
| W21 | Limit warehouse pressure and prioritize urgent repair | Weighted pools, explicit priorities, fairness and separate rate controls | Restart cannot lose reservations or reset all budgets |
| W22 | Scheduled operation without resident Rustflow | Finite reconciliation plus shipped wake integration | Every unfinished campaign exposes its next work/wakeup condition |
| W23 | CI/branch isolation and promotion | Isolated logical scope and physical staging with exact manifests | A branch run cannot silently modify production resources |
| W24 | Finite invocations on replaceable runners | Optional shared transactional store profile and qualified remote jobs | Authority is durable before dispatch; restoring backup is not continuation |

This coverage is substantially broader than a task scheduler plus a catalog. It is still one orchestrator, not a collection of unrelated control services.

## 3. Architectural alternatives and the chosen structure

| Approach | Attractive property | Failure under this assignment | Decision |
|---|---|---|---|
| Keep tasks as the only core entity and implement assets in a plugin | Small apparent change | Core cannot reliably reason about asset partitions, checks, publication, or reuse; plugins duplicate policy and state | Reject |
| Replace the system with an asset-first engine and adapt tasks afterward | Strong data-centric presentation | Risks losing ordinary effects/lifecycle tasks, duplicating execution, and weakening existing guarantees | Reject |
| Add shared data semantics to the existing native kernel, with several authoring styles | Preserves one correctness boundary and supports mixed work naturally | Requires disciplined identity, lowering, and publication changes | **Choose** |

Retain the seven-crate side-effect boundaries proposed in D01. Put pure records and IDs in `flow-model`, pure normalization/planning/reduction in `flow-core`, authoring conversion in `flow-frontends`, authoritative transactions and immutable storage in `flow-store`, physical work and adapters in `flow-runtime`, read-only projections in `flow-inspect`, and composition in `flow-cli`. These are existing proposed responsibilities, not evidence that the source tree exists. [B1, D01]

Do not introduce a rules server, mandatory graph database, second scheduler, metadata microservice, private dependency on uv/ty internals, or a plugin that becomes a second publication authority. A shared core can expose different intermediate representations without giving each representation its own mutable truth.

## 4. The semantic model: exact additions and existing concepts to reuse

### 4.1 Identity and ownership

An `AssetKey` is an explicit logical identifier, independent of task path, source-code location, provider URI, physical schema, and run. Preserve typed canonical identifiers and normalization rules from D03. Physical aliases are scoped mappings—not identities inferred by matching table-name suffixes.

Keep identity and deployment scope distinct. The same logical product can exist in `production`, a branch, or a test workspace without changing its definition merely because credentials or physical storage differ. Every binding must nevertheless include the actual destination/account/environment scope relevant to execution and reuse.

Changing a producer implementation creates a new definition/producer revision, not a new dataset identity. Replacing the meaning of a public data product incompatibly requires an explicit contract/version transition. An alias or rename cannot override a changed computation fingerprint.

### 4.2 Proposed normalized records

These are additional or extended record contracts, not a demand for a public class per row.

| Record | Required contents and purpose |
|---|---|
| `AssetDefinition` | AssetKey; revision; description/owners/tags; kind; partition-space reference; declared inputs and mappings; producer alternatives; checks/contracts; automation; logical publication scope |
| `ProducerBinding` | Binding revision; resolved task or producer graph; input/output mappings; applicable partition domain; subset capability; execution grouping; declared physical write/effect footprint |
| `PartitionSpaceRevision` | Named typed axes; calendar/tzdb revisions; finite bounds; static or observed membership identities; sparse tuple relation; retirement semantics |
| `AssetBinding` | AssetKey and partition coordinate mapped to an existing task `OutputUnit`, qualified external reference, or virtual definition |
| `MaterializationRecord` | AssetKey/partition; exact data reference; producer attempt/group; definition/environment references; consumed-input vector; observation strength; supplied metadata |
| `ExternalDataRef` | Provider/account/resource scope; snapshot/version selector; schema identity; read-binding capability; retention/expiry; integrity and observation evidence; guarantee class |
| `CheckEvidence` extension | Exact ordered/labeled subject vector; check implementation/configuration/environment; contextual dependencies; verdict/severity; evaluation time; expiry or valid-context predicate |
| `ReleaseGroup` | Definition revision; target membership rule; exact member-set snapshot; atomic publication requirement; shared check/compatibility requirements |
| `PublicationSnapshot` | Structurally shared maps of task outputs and named asset-partition bindings; release references; scope; immutable root identity |
| `Demand` | Target; causal source/occurrence identity; policy revision; desired code/input/check semantics; finite attempt/remediation budget; fulfillment/cancellation/supersession state |
| `PolicyEvaluation` | Policy AST revision; fact/projection cut; explicit clock; correlation scope; prior temporal state; decision proof; deferred work; next deadline |
| `CleanupObligation` | Resource-creation intent/handle; ownership scope; dependent work; cleanup policy; authorization requirements; attempts and unresolved state |

Continue using existing ResultIds, Attempts, EffectIntents, CheckEvidence, AcceptanceEvents, DecisionDeltas, and content-retention contracts. Extend rather than parallel them. Two attempts with equal output bytes can share stored content while retaining different provenance. Acceptance remains contextual; equal data does not imply equal permissions, freshness, or provenance suitability. [B1, D03, D05, D10–D12]

### 4.3 Producer relationships and subsetting

Support one-to-one, one-to-many, graph-to-one, and graph-to-many production. Each selected asset-partition resolves to one active producer binding in its scope. Multiple alternatives are allowed; uncontrolled simultaneous writers to the same logical product are not.

The producer contract must distinguish three sets: **requested assets**, **outputs the selected computation necessarily produces**, and **physical locations/effects it may modify**. Selecting one output of a shared warehouse job may still require executing the whole group. That enlargement must be visible in the plan and authorized before work begins.

Multi-task production has an explicit output/materialization boundary. Intermediate task outputs remain independently inspectable and retryable without being forced into the enduring asset catalog. Graph-backed assets in Dagster provide a useful precedent for this distinction. [R01]

### 4.4 Three dependency meanings, one resolved plan

Retain declared data dependencies, control dependencies, and observed lineage as distinct edge types. Add release/check dependencies explicitly. Observed lineage can refine impact evidence but cannot silently authorize execution or rewrite a reviewed definition.

Validate the instantiated executable graph after producer resolution, partition mappings, check gates, and control edges are combined. Acyclic task and asset views do not guarantee an acyclic combined plan.

Do not reject every asset-level cycle: `balance[day]` depending on `balance[day-1]` is a legitimate cumulative computation when its seed and finite horizon are defined. Validate the partition-instance graph, or prove well-foundedness for the supported lag relation. Same-partition recursive cycles and negative policy cycles require explicit rejection.

## 5. Compilation and planning

### 5.1 One lowering pipeline

Use this logical sequence:

`Python/YAML/component declarations → normalized DefinitionBundle → asset/partition selection → producer and input resolution → executable Plan → existing reducer/runtime`

A DefinitionBundle contains semantic definitions, locked component/provider capabilities, static metadata, source maps, policy ASTs, and references to captured construction observations. Python compilation occurs only at an authorized build/definition step. Historical inspection, stored-plan evaluation, and no-change reconciliation must not repeatedly import user code or contact warehouses.

This follows the baseline's pure-core separation. Airflow's warnings about expensive top-level parsing and Dagster's advice to prepare production dbt manifests during the build reinforce the importance of this boundary. [B1, D04–D05; R02, R18]

### 5.2 Input resolution is not ordering

An input binding must identify the desired logical product/partition, resolve an exact data reference, and record why that reference is eligible. “Run after upstream” does not establish which upstream version is consumed.

Resolution policies should include exact version/release, latest eligible within an explicit scope, original historical inputs, and repair with refreshed inputs. Resolve “latest” once for the applicable plan segment; do not substitute a different reference during a read because the chosen version expired.

For required external inputs, enforce snapshot/version binding at the physical read. A token stored in metadata is insufficient when execution queries the live table instead. [B1, D05.2]

### 5.3 Preserve the existing plan/action model

Asset planning lowers into the existing actions: `EXECUTE`, `REUSE`, `CONDITIONAL`, `WAIT`, `BLOCKED`, `VALIDATE`, and `PUBLISH`. Remote submission, provider observation, and cleanup are implementations or explicitly authorized tasks under that model—not a competing set of execution states.

The immutable plan pins the acceptance event, selected definitions, exact inputs, membership/expansion identity, policy, relevant observations, effects, limits, and authorization. Runtime changes produce DecisionDeltas. Stale apply remains a structured failure, not a silent rebase. A successor plan may be generated automatically only under an explicit preauthorized scope, and must be a new retained plan with renewed evidence as necessary. [B1, D05.1]

### 5.4 Shared computation and independently inspected outputs

An execution group is a batching boundary, not a substitute for data identity. A dbt invocation can run many selected models and return individual model outcomes, checks, and lineage. A Spark job can produce many partition results. A local graph can be reexecuted at its internal retry boundaries.

The adapter must truthfully report unsupported subsetting, unverifiable intermediate outputs, partial completion, and inability to prevent internally executed downstream work after a check failure. The planner may stage the entire group and gate external publication afterward; it must not claim stronger within-group prevention than the engine provides.

## 6. Publication: one authority, independent products, coherent releases

### 6.1 Preserve one accepted snapshot

Extend the workspace's immutable candidate/publication map with named asset-partition bindings and release-group references. An independently publishable product changes selected leaves; all unchanged leaves remain referenced. An atomic group updates its entire required set through one root transition.

Do not create an independently authoritative `asset_current` database or unrelated mutable per-asset pointer protocol. An `asset_current` table may exist as a rebuildable index of the committed snapshot, updated in the same owner transaction.

Readers needing a consistent pair pin a release or one publication snapshot. Reading two unrelated “latest” names in separate calls cannot imply cross-call snapshot consistency.

### 6.2 Adopt a versioned persistent map for the full release

The current canonical full-map identity requires O(N) work. Repeating that for every single-partition update would undermine the DataOps model at large catalog sizes. D23 already identifies the successor-map decision as an explicit format boundary; it must be resolved for this full-release architecture rather than deferred indefinitely. [B1, D23.1]

Recommended design: a canonical content-addressed radix tree over typed, length-delimited canonical keys, with deterministic child ordering and deterministic leaf/collision encoding. Store a versioned root manifest; update only paths for changed keys. The same logical map must yield the same root regardless of insertion order, thread scheduling, or previous split history.

Use a new registered identity domain and candidate/publication schema revision. Preserve old domain bytes and readers as required by the actual supported format matrix. Do not rebrand `localflow\0` identity bytes or silently replace the existing JCS-map hash with a tree hash.

The content store installs and verifies new tree nodes before the owner commits a root referring to them. Shared nodes are immutable. Retention must trace accepted roots, active candidates, pinned inputs, readers, and retained histories. Full export/verification remains proportional to exported content; structural sharing is not a claim that all historical analysis becomes constant time.

### 6.3 Validate more than disjoint writes

A publication proposal carries the expected parent acceptance event, write set, exact input/read set, relevant check/contract/policy revisions, observed membership/range predicates, required approvals, and physical effect scope.

The first commit against a parent wins. A second proposal based on that parent remains stale even when its direct write keys differ. An explicit successor can reuse computed results if its assumptions still hold, but must re-evaluate affected compatibility and membership predicates.

**Counterexample:** An invariant requires A+B≤1. From A=0,B=0, one candidate sets A=1 and another sets B=1. Both pass independently against the old snapshot; merging their disjoint writes yields A=1,B=1 and violates the invariant. A write-conflict-only merge is insufficient.

Membership changes create a related problem: “all required tenants checked” becomes false when a new required tenant appears. Pin/query-check the domain revision or relevant predicate range, not just rows that happened to exist during planning.

### 6.4 Commit protocol

1. Resolve intent replay/collision using its exact request digest. An already committed identical intent returns its original receipt without changing the current head.
2. Verify content under retention guards and check all required version/context bindings.
3. Validate current owner/incarnation, expected parent event, and applicable publication scope.
4. Require complete requested membership, affirmative required checks, valid approvals, and no relevant unresolved safety barrier.
5. Insert a fresh acceptance event; atomically change the snapshot root and its derived indexes; commit the intent receipt.
6. Acknowledge only after the required durability barrier.

Bulk I/O and provider operations occur outside the short metadata transaction. Rollback creates a fresh acceptance event and rechecks current availability and policy; it does not revive an old parent event or undo external effects. These preserve existing D11 properties rather than replace them. [B1, D07, D11]

### 6.5 Separate candidate use from public acceptance

A check must read a candidate before public acceptance. A downstream task in the same isolated candidate graph may consume it once that edge's required checks are satisfied, without requiring a global publication first. Otherwise write–check–publish workflows acquire artificial cycles.

Use the same evidence evaluator with explicit scopes—candidate inspection, candidate consumption, and publication—not three unrelated validation engines. A successful candidate-read decision is not automatically a public-release decision.

### 6.6 Physical publication is a separate capability

A rejected Rustflow result does not undo `CREATE OR REPLACE` against a production table that already occurred. Three explicit modes are necessary:

| Mode | Meaning | Guarantee |
|---|---|---|
| Managed/staged | Producer writes isolated content or a retained provider version; checks precede visibility | Previous accepted data can remain available while a candidate is rejected, subject to retention |
| Provider-atomic | Adapter can atomically expose a precisely specified object/table/release unit | Atomicity is exactly that qualified unit, not arbitrary cross-system transactions |
| Observed in-place | Existing job mutates its live destination; Rustflow records and checks afterward | Honest monitoring and rejection status, but no prevention of earlier external visibility |

Managed/staged should be the default for built-in producers claiming safe publication. Unsupported guarantees must fail preflight or require explicit observed-in-place selection; never silently degrade.

Iceberg audit branches illustrate staging and validation before advancing the main branch. Its atomic metadata updates and optimistic retry validation are useful design precedents, not a generic multi-store transaction offered by Rustflow. [R17, R19]

## 7. Partitions, dynamic work, and repair

### 7.1 Typed sparse partition spaces

Support static keys, dynamic keys, hourly/daily/weekly/monthly and registered business-calendar windows, and finite multidimensional compositions. Use typed coordinates with named axes; do not encode arbitrary tuples by joining strings with `/` or infer a Cartesian population from independent axis lists.

A partition domain has a revision and, when externally discovered, a captured membership cut. Addition, retirement, correction, and deletion are distinct events. Retiring a tenant does not erase its historical partitions or make a previous completeness claim refer to a different population.

Store actual half-open UTC boundaries, calendar keys, timezone, and tzdb/calendar identities as already required. A business day is not universally 24 hours. A calendar update creates a new planning identity; it cannot silently rewrite prior partition boundaries. [B1, D13]

### 7.2 Full mapping library

Ship mappings for identity, broadcast of an explicitly unpartitioned input, time overlap/rollup, trailing windows, predecessor/state dependencies, axis projection, keyed lookup/equijoin, calendar alignment, bounded explicit mapping tables, union, and composition.

Each mapping must implement a bounded forward query and a conservative inverse-impact query. Compositions carry their definition and membership revisions. A table mapping is a captured typed relation, not arbitrary Python invoked inside planning.

Support a qualified extension point for unusual mappings, but standard mappings must not require a custom class. Dagster's documented mappings show the operational importance of different upstream/downstream granularities and also show that copying another product's current extension limits is not necessary. [R05]

### 7.3 Cumulative computation and semantic changes

Preserve `RESTATE` and `EFFECTIVE_FROM` from D13. Restatement recomputes affected historical units under changed semantics. Effective-from retains earlier semantics before a declared boundary. A partition crossing that boundary requires an explicit supported split, not an implicit mixture.

Cumulative assets carry predecessor-state references and a declared seed/boundary. Repair expands their actual dependent closure. No index can make a truly cumulative all-future dependency sparse; the operator should see that cost before dispatch.

### 7.4 Dynamic task mapping is not a partition registry

Persistent data partitions and transient work-item expansion are separate concepts. A task can map over chunks without creating permanent catalog products for each chunk.

Preserve complete bounded expansion validation before child admission. Add explicit `zip_strict`, `zip_shortest`, and `zip_longest(fill=...)` modes rather than silently changing the existing strict zip behavior. Provide map/filter/reduce, repeated mapping, bounded nested task-group templates, cross products with overflow checks, and ordered collection by declared source order or canonical key.

Filtered/skipped children remain accounted for. Empty expansion is not evidence that a required dataset exists. Fan-in should consume a manifest or streaming artifact reference; it should not force millions of results into the coordinator or a giant control-channel payload. [B1, D05.4, D09; R06]

### 7.5 Backfills are durable campaigns

A campaign captures its requested target relation; code/contract/input policies; existing-result treatment; execution batching; concurrency and priority; deadline/cost limits; publication grouping; and completion criteria.

Provide missing-only, failed-only, changed/invalid, and explicit-all selections, with pause, cancel, resume, and dry-plan inspection. Code/input mode must distinguish reproduction from recomputation with current corrected inputs. Newly arriving source data does not silently change a frozen campaign; a successor repair campaign can deliberately incorporate it.

Batching is provider-aware. A range-capable warehouse operation may produce many partition records in one job. Shared execution does not automatically mean atomic publication of those records. Report per-partition outcomes even when their physical execution is shared. Airflow and Dagster backfill controls provide relevant practical precedents, with different run/partition emphasis. [R14, R15]

## 8. Automation and workflow composition: complete, typed, and bounded

### 8.1 Separate five decisions

Do not represent everything with one overloaded “should run” flag.

| Decision | Question | Output |
|---|---|---|
| Demand creation | Has an operator, occurrence, event, or maintenance policy requested a result? | Durable Demand with a causal identity |
| Readiness | Are the exact mapped inputs, source conditions, and permissions adequate? | Eligible, waiting, or blocked with evidence |
| Work planning | Must this demand compute, reuse, validate, or wait for observation? | Existing Plan actions |
| Admission | May this work consume the required resources now? | Atomic reservations or retained waiting state |
| Acceptance/publication | Does this particular candidate satisfy the applicable policy? | Evidence-bound decision and, when authorized, a committed snapshot |

An OR between time and data events concerns demand creation. Requiring all same-period inputs concerns readiness. A freshness deadline concerns a time-dependent condition. Their interaction must be explicit, rather than inferred from a schedule string. Airflow's documented combined time/asset timetable and Dagster's declarative conditions demonstrate why these distinctions matter. [R10, R11]

### 8.2 Recommended expression algebra

Ship a versioned typed AST with:

- Boolean composition: all, any, not, and k-of-n.
- Fact predicates: missing, unavailable, invalidated, in progress, checks passed/failed, contract compatible, source finality, and qualified data-version change.
- Event predicates: schedule occurrence, new domain member, upstream update, run/check transition, and explicit external signal.
- Temporal operators: newly-true, since/reset, until, deadline, window membership, debounce/coalesce, and throttle.
- Quantifiers: every required mapped partition; any mapped partition; every upstream asset having a matching partition; at-least-k; and explicitly scoped coverage fractions.
- Correlation selectors: target partition tuple, business interval, release/cohort ID, or explicit typed key.
- Selection algebra: union, intersection, difference, upstream/downstream closure, and bounded attribute/ownership filters.

These operations are a language of orchestration decisions, not permission to run arbitrary code within the scheduler. Unusual computations can execute as ordinary supervised tasks and return typed observations or mapping manifests.

Make quantifier names deliberately unambiguous. Dagster's documented `all_deps_match` means that every upstream asset has at least one matching partition, not that every required upstream partition matches. Both are useful semantics; Rustflow should expose them separately. [R11]

### 8.3 Unknown is not false, and not-failed is not ready

Use three-valued logic internally: TRUE, FALSE, UNKNOWN. Negating UNKNOWN returns UNKNOWN. A source discovery gap, missing mandatory evidence, or unverified snapshot does not become ready because a negative query found no failure row.

An all-members condition also requires complete knowledge of its expected set. Mathematical vacuous truth for an empty set is not by itself operational completeness. Require an explicit `allow_empty` rule and affirmative complete discovery before an empty population satisfies production expectations.

Readiness evidence and existing B/U safety barriers remain different dimensions. A diagnostic or notification task can depend on status facts without consuming unavailable data; unrelated uncertainty must not globally freeze all incident response. A task that actually consumes the uncertain output remains gated.

### 8.4 Durable temporal semantics

State belongs to `(policy revision, AST node identity, target/correlation scope)`, not one global cursor for an entire project.

Define `since(start, reset)` as a retained latch, with reset taking precedence when both occur in the same resolved cohort/evaluation. Define first activation explicitly: event-oriented policies default to an established activation cut; including existing history is a declared activation/backfill option. Maintenance policies state their desired horizon rather than silently inspecting all history or only the latest partition.

Persist debounce deadlines, coalesced causes, rate tokens, last acknowledged event cuts, and bounded retry state. Use explicit time observations and preserve D09 clock-uncertainty behavior across reboot. Changing an AST revision requires a declared activation/state-transition policy; it cannot reinterpret a previous cursor under different semantics.

### 8.5 Demand identity prevents infinite scheduling

A demand key includes policy revision, logical target, relevant causal occurrence/source-version set, and semantic computation context. It does **not** include incidental evaluation time or a fresh random ID on every tick.

A stable `missing` or `failed_check` condition must not continually mint new unlimited attempts. The existing demand remains pending, failed, fulfilled, superseded, or canceled. It can consume only its recorded retry/remediation budget. A genuinely new source version, scheduled occurrence, policy revision, or explicitly authorized operator request can create a new demand.

Failed data checks should normally hold publication and notify. A declared remediation recipe may authorize bounded recomputation, a different data source, or a specific repair. “Retry until the data becomes correct” is not a safe default. Airflow explicitly warns that persistent event predicates can repeatedly schedule work; this is a design failure to avoid, not an obscure corner case. [R12]

### 8.6 Transactional event-to-work processing

Commit the evaluation decision, updated temporal/cursor state, durable demand/dispatch request, and delivery outbox entry in one owner transaction. A crash before that commit replays the input. A crash afterward finds the same request/receipt. Advancing a cursor and later writing the request in a separate transaction can permanently lose work.

An outbox does not grant exactly-once behavior to arbitrary downstream APIs. Delivery uses the existing effect-intent contract, including idempotency scope, authorization, and uncertain outcomes. Notifications may be at-least-once when their destination cannot deduplicate.

### 8.7 Compositional evaluation without nontermination

Evaluate fact predicates first. Then compute positive demand/dependency closure using a bounded worklist. Positive references to work already demanded in the pass can reach a least fixed point. Reject cyclic negative dependencies such as “request A only if B will not be requested; request B only if A will not be requested.”

Stratification, explicit correlation scopes, and finite domain bounds prevent a convenient expression language from becoming an unbounded recursive scheduler. Keep a simple full-evaluation oracle and compare optimized incremental decisions—including reason traces—against it.

### 8.8 Complete common control-rule library

Extend D09's narrow initial named-trigger set through a versioned profile. Retain its distinction between definitive failure, cancellation, skip, pending, barrier, and uncertainty. The following are proposed Rustflow predicates after shared safety/data gates, not a claim of perfect Airflow state equivalence.

| Preset | Proposed meaning for direct control parents |
|---|---|
| `all_success` | Every parent is S |
| `all_failed` | Nonempty set; every parent is definitive F |
| `all_done` | Every parent is terminal S/F/K/C |
| `all_done_min_one_success` | All terminal; at least one S |
| `all_skipped` | Nonempty set; every parent is K |
| `one_failed` | At least one definitive F; does not require other ordinary parents to finish |
| `one_success` | At least one S; does not require other ordinary parents to finish |
| `one_done` | At least one S or F |
| `none_failed` | All parents S/K; cancellation does not silently qualify |
| `none_failed_min_one_success` | All parents S/K and at least one S |
| `none_skipped` | All parents S/F; no K or C |
| `always` | No additional control-status wait; required inputs and safety gates still apply |
| Setup-aware completion | Scoped lifecycle predicate: setup acquisition and work terminality evaluated separately |

Root validity and empty-parent behavior are specified per preset; preserve the baseline's limited root-valid forms unless explicitly amended. Early triggers do not bypass required data readiness. Do not import an Airflow “removed task” state into a frozen Rustflow plan merely to claim name parity. [B1, D09; R07]

### 8.9 Durable setup/teardown

A resource scope creates a cleanup obligation when acquisition may have occurred. It links exact resource identity, creation intent, owner scope, teardown method, and applicable authorization. Cleanup can run after successful work, failed work, cancellation, or a later reconciliation invocation when safe.

A Python `finally` block is insufficient when the coordinator or machine disappears. The obligation must survive in authoritative state. If setup's outcome is uncertain, first reconcile resource existence/ownership; do not delete an unrelated object because a name happens to match.

Show data-production and cleanup outcomes separately. A successful teardown must not make an unsuccessful data product appear successful. Airflow's setup/teardown model is a useful workflow precedent; Rustflow should add the durable intent/recovery guarantees appropriate to finite operation. [R08]

## 9. Checks, contracts, freshness, and current usability

### 9.1 First-class checks without a parallel engine

Extend existing checks to assets, partitions, release groups, and labeled multi-subject vectors. Checks can run with production, on existing retained data, or under their own schedules. Their work is still executed through ordinary native planning and supervised/provider tasks.

Ship standard checks for schema compatibility, required columns/types, nullability, unique/composite keys, accepted values, numeric bounds, referential integrity, row-count/volume expectations, cross-table reconciliation, source completeness, event-time freshness, and declared statistical drift tests. The SQL/provider package should implement these directly; users should not write an adapter merely to count rows.

Statistical checks must expose baseline identity, sample population, tolerances, and uncertainty. A sample does not prove full equality. Declared passing evidence must describe what was actually checked.

### 9.2 Affirmative evidence and cacheability

Preserve PASS, FAIL, ERROR, and NOT_RUN, with severity separate from verdict. Required ERROR or NOT_RUN blocks the applicable acceptance decision. Dagster's API documents a no-result case that permits downstream execution with a warning; Rustflow's existing affirmative-evidence contract should not be weakened to mimic that behavior. [B1, D11; R13]

A reusable evidence key includes the exact subjects and all relevant check dependencies. A schema check on immutable content can be stable; a freshness check expires with time; a provenance check may depend on which attempt produced equal bytes; a permission check depends on current authority. A cross-asset check binds all of its subjects, not merely the asset receiving the badge.

When a check implementation or threshold changes, plan validation over retained results first. Recompute the producer only when needed. If required evidence is expired at publication, reevaluate it rather than treating a historical PASS as timeless.

### 9.3 Contract lifecycle

Define contract revisions, provider-aware type interpretation, compatibility mode, effective boundary, required checks, and consumer scope. Support exact, backward-compatible, and explicitly consumer-negotiated policies. Record breaking changes and deprecations as deliberate transitions, not informal tags.

Compatibility needs semantic information beyond column names: units, key definitions, time interpretation, nullability, and accepted-value domains can change meaning without changing a basic physical type. Enforced checks should identify which dimensions they cover.

dbt contracts are valuable input but vary by materialization and platform; they do not automatically cover every Rustflow quality or compatibility requirement. Import their declared scope rather than converting every dbt contract into a universal native guarantee. [R03]

### 9.4 Health is a vector, not one green boolean

The asset view should distinguish desired coverage, physical availability/integrity, current published reference, present eligibility under policy, quality evidence, source completeness/finality, event-time freshness, last production attempt, and observation/projection lag.

A failed refresh can coexist with a usable older retained result. A previously accepted reference can become ineligible under a changed policy without its bytes changing. A published external table can become unavailable after provider retention expires. None of these should be compressed into “last run succeeded.”

Every health evaluation shows its fact cut, observation time, evaluation time, and the expected population/horizon. Stale observation may yield UNKNOWN rather than a comforting healthy state. Last-known-good use must have explicit age/compatibility rules; publication history itself is not perpetual authorization to serve a result.

## 10. Provider integration and external computation

### 10.1 Three capabilities, one ergonomic resource

Separate the engineering interfaces for job execution, data observation/reading, and publication. A user-facing provider resource can bundle all three, so the user does not need to understand every interface.

| Interface | Required methods/concepts | Guarantees it must declare |
|---|---|---|
| Job driver | Describe capabilities; submit under intent; find/reconcile by request identity; observe; request cancel | Submission deduplication namespace/retention; handle recovery; terminal/quiescence evidence; cancellation limits; scope/authorization |
| Data adapter | Resolve reference; enumerate bounded partition/schema observations; open version-bound read or execute version-bound checks | Snapshot meaning; schema selection; version retention; read consistency; partition/completeness visibility; read-only boundaries |
| Publisher | Stage or identify candidate; prepare/validate visibility change; commit/reconcile intent; inspect current reference | Exact atomic unit; expected-parent support; competing-writer handling; prior-version retention; rollback/compensation limits |

Implement these within the existing runtime/effect boundary, not as a universal operator class with arbitrary deserialized callbacks. Version the capability document and record the selected contract identity in plans/results.

### 10.2 Remote submission protocol

Before dispatch, persist the exact intent, stable request key, destination scope, capability version, deadlines, authorization, and external reservations. Then issue the authorized request. Persist the handle when known before yielding. If the response is lost, reconcile using the original request identity; do not create a new job merely because no handle reached the client.

Databricks documents an idempotency token that can return an existing run rather than launch another. This is a useful provider-specific building block. It guarantees the submission behavior described by that API, not exactly-once SQL effects within the job. [R16]

A remote job's success is separate from readable output, correct output, accepted output, and published output. A local timeout is separate from remote cancellation. A disappeared lease is separate from proven job termination. Release reservations only on qualified evidence or an explicitly reconciled allocation policy—not on CLI exit.

### 10.3 Snapshot references need lifetime and read semantics

Do not treat all “snapshot IDs” as interchangeable. A PostgreSQL exported snapshot is available for import only while the exporting transaction remains open. It is not a durable cross-invocation data version by itself. A finite workflow needing later replay may need a retained versioned table, durable export, or another qualified storage feature. [R20]

An object-store ETag is a conditional-operation token with provider-specific meaning, not a universal content digest. Version IDs and content hashes also answer different questions. The data adapter records and enforces the actual guarantee rather than flattening every field into a generic version string. [R21, R22]

### 10.4 dbt must be a first-party path

A supported dbt package should import a pinned manifest, preserve model/source/test identity and dependencies, lower selected models to delegated execution groups, bind output/check metadata to the correct nodes, and preserve source-map links back to the project.

The manifest contains the project graph even when only a subset executes. Its schema version is not identical to the dbt version. Validate the actual artifact schema; use runtime results to identify executed, failed, skipped, and absent outputs instead of treating every manifest entry as a materialization. [R23]

Preserve dbt's own internal graph and efficient batching. Do not spawn a separate dbt process for every model just to produce native asset rows. Ephemeral models are virtual/intermediate definitions. Staged schemas, exact source references, and output publication must be coordinated with the actual adapter; grouping does not magically isolate an in-place production model.

Import dbt tests as precise evidence where their subject/scope can be identified. A model with multiple dependencies or a cross-model test must retain the relevant subject vector. Tests that do not run are not passes. Required native gates within a delegated group require a qualified engine behavior; otherwise isolate the group's outputs and gate its publication afterward.

### 10.5 Recommended full-release integration qualification set

This is a finite integration contract, not a claim of universal provider parity. Packages are optional to install/use; the selected supported packages must be delivered and qualified with the release.

| Package/profile | Required end-to-end use | Important constraint |
|---|---|---|
| Managed local files and typed values | Produce, check, reuse, publish, retain, restore | Immutable private staging and existing content guards |
| Local SQL/DuckDB | SQL transformations and standard checks over versioned inputs/outputs | Use private managed databases/files per execution or a qualified write-ownership arrangement; never imply unsupported multi-process writes [R24] |
| dbt integration | Manifest import, delegated selected build, test/results projection, staged publication recipes | Exact engine/artifact/warehouse adapter versions are a compatibility matrix |
| PostgreSQL data adapter | External table observation, schema/quality checks, versioned-table staging and controlled publication | Transaction snapshots are not indefinite replay artifacts [R20] |
| S3-compatible object profile, qualified specifically against supported services | Version-bound data reads and storage-mediated observation replay | “S3-compatible” is not proof of identical conditional/versioning behavior |
| Databricks independent jobs | Submit, response-loss recovery, finite reconciliation, cancel, output/check binding | Provider submission guarantees and data guarantees are separately qualified [R16] |
| Iceberg-capable execution/publishing profile | Snapshot-pinned reading and write–audit–publish integration | Actual engine/catalog combination and schema behavior matter [R17, R19] |
| Generic argv and explicit HTTP job recipes | Existing scripts and documented submit/status/cancel endpoints | Configuration describes bounded requests and extraction; strong claims only for registered/qualified contracts |

The generic HTTP recipe should handle standard authentication references, bounded JSON request/response fields, JSON-pointer handle extraction, polling/backoff, and endpoint-specific idempotency configuration without forcing a custom class. It must not assume that two similarly named status fields have identical semantics. Unknown contracts remain explicitly weaker, with uncertainty preserved.

### 10.6 OpenLineage remains storage-mediated evidence

Preserve D22's read-only source model. Producers/helpers write their own durable storage. Rustflow reads only when invoked. Do not reintroduce an HTTP ingestion service, Kafka consumer, source deletion, or source acknowledgment authority into core.

Keep the three distinct positions: discovered source cut, durably ingested receipt cut, and applied projection cut. Preserve immutable object/frame receipt keys, incomplete discovery, integrity staging, source ordering, privacy, and conflict handling. Required observations gate only their selected consumers; optional late lineage must not block unrelated work. [B1, D22]

A run ID identifies a run across multiple state updates, not each individual event. Dataset namespace/name normally describe external identity. Map them explicitly to scoped native AssetKeys and preserve trust/provenance; do not deduplicate every event by run ID or let an imported COMPLETE event authorize native acceptance. [R25]

## 11. An intentional authoring and operator experience

### 11.1 The public vocabulary should stay small

Most authors should work with assets, tasks, inputs/partitions, checks, policies, and resources. The engine should create attempts, evidence bindings, receipts, snapshot nodes, demand identities, and dispatch records automatically.

Provide shipped, versioned components for SQL assets, dbt projects, object ingestion, remote jobs, and ordinary checks. Reuse the existing Blueprint/component machinery internally. A standard warehouse task should not require the user to implement a Blueprint factory, an I/O manager, a sensor, an operator, and an asset wrapper to connect one table.

Python and YAML are equally expressive over the supported normalized model. Python offers typed combinators and decorators; YAML expresses the same AST through validated data. No scheduler semantics should exist only in a Python helper. Dagster's component approach supplies useful authoring precedent without requiring Rustflow to copy its runtime architecture. [B1, D04; R26]

### 11.2 Proposed simple Python surface

**Illustrative proposed API, not currently implemented or registered syntax.** This example references an already declared upstream asset; project resource and execution profiles are configured once.

```python
from flow_sdk import asset, Input, Partitions, Checks, Policy

days = Partitions.daily(start="2026-01-01", timezone="UTC")

@asset(
    key="sales/daily_revenue",
    partitions=days,
    inputs={"orders": Input.asset("sales/clean_orders", mapping="same")},
    checks=[Checks.json_schema("contracts/daily_revenue.json")],
    automation=Policy.maintain(horizon="30d"),
)
def daily_revenue(orders):
    return {"revenue_cents": sum(row["amount_cents"] for row in orders)}
```

The decorator creates a producer binding. The input is resolved to an eligible pinned reference for the requested partition. The normal managed-value codec stores the returned typed value. The check runs against that exact candidate. Publication follows the declared project/release policy. The author does not manually construct a manifest or acceptance receipt.

For large tables the standard SQL/provider component should operate on references, not materialize a full table into Python merely to match this example. Managed value loading remains a worker concern with its own bounds, not coordinator deserialization.

### 11.3 Proposed YAML surface for the same kind of standard work

**Illustrative proposed syntax, requiring a versioned schema amendment.** All references are resolved against the project registry; unknown fields or unresolved resources fail validation.

```yaml
assets:
  sales/daily_revenue:
    kind: sql
    resource: analytics
    query_file: sql/daily_revenue.sql
    partitions: days
    inputs:
      orders:
        asset: sales/clean_orders
        mapping: same
    checks:
      - schema: contracts/daily_revenue.yaml
      - not_null: [business_date, revenue_cents]
    automation:
      maintain:
        horizon: 30d
    publication:
      release: daily_finance
```

The SQL component must bind input relation identifiers using its validated dialect-aware mechanism and scalar parameters through parameter binding. It must not interpolate arbitrary YAML strings as executable SQL or introduce a general-purpose template evaluator into the passive frontend.

### 11.4 Advanced composition should add intent, not scaffolding

A declarative policy should be able to say: demand work on a weekday occurrence or a qualified input change; correlate by business date and tenant; coalesce bursts for a declared interval; require every mapped input to be eligible and final; respect a warehouse pool and deadline; and publish the defined release after its checks pass.

The author should specify those conditions, not implement event replay, cursor storage, retry identity, and request deduplication. Common presets expand to a visible AST. `explain-policy` shows the expanded predicates, horizon, quantifiers, first-activation behavior, and context dependencies before activation.

For example, this **proposed declarative syntax** makes the distinction visible:

```yaml
automation:
  demand:
    any:
      - cron: {expression: "0 6 * * 1-5", timezone: UTC}
      - input_changed: {selection: required_inputs, identity: data_version}
  correlate_by: [business_date, tenant]
  coalesce: {within: 2m}
  readiness:
    all:
      - inputs: {quantifier: every_mapped_partition, eligible: true}
      - completeness: {selection: required_inputs, state: final}
```

The declared asset supplies the finite target domain and mappings. A time occurrence or qualified data change creates demand; neither bypasses the all-mapped-input readiness gate. These names describe intended schema semantics, not an existing implementation. Coalescing retains its causal inputs until fulfillment/supersession; it is not permission to advance a source cursor and forget unfinished work.

### 11.5 Commands should share an operator language

Retain the baseline's internal `flow` command naming unless the separate public-name decision changes it. Proposed command additions or extensions include:

```text
flow plan --select asset:sales/daily_revenue --partition 2026-10-17
flow check --select asset:sales/daily_revenue --partition 2026-10-17
flow explain <plan-or-demand-id> --why-not
flow backfill --select group:finance --from 2026-01-01 --through 2026-09-30
flow repair --from-observation <receipt-id>
flow assets show sales/daily_revenue
flow tick --through <explicit-time>
flow reconcile --job <native-intent-id>
```

These are proposed interfaces, not commands claimed to run in the supplied archive. CLI and browser use the same selection parser, read models, status vocabulary, and explanations. The browser remains read-only unless a separately authorized control-API change is deliberately made; launching work can be presented as a generated CLI command.

`flow plan` should show what is selected, why closure expands, which exact data it will read, what it will actually execute or mutate, which checks it needs, and what can become visible. Dry-plan should never contact a warehouse unless the user has explicitly requested a separate observation operation.

### 11.6 Defaults are part of the product

Ship named, qualified operational profiles selected once by project initialization or explicit configuration. They provide finite limits, retry policies, codecs, staging conventions, and safe publication behavior. The resolved profile revision is pinned in the plan. This satisfies the existing “fully materialized finite profile” rule without forcing every author to spell out dozens of engine limits.

Avoid magic producer selection, silent empty-input success, automatic unsafe in-place publication, hidden infinite catch-up, accidental production resources in branch runs, or “latest” substitution during a read. These are consequential choices and deserve visible configuration or an actionable error.

### 11.7 Usability qualification

Before release, have engineers unfamiliar with the internals complete the following without custom infrastructure code: author a daily SQL asset; add a cross-table check; combine time and data triggers; repair one corrected day; resume a lost-response remote job; isolate a branch run; and diagnose an old-good/new-failed asset.

Record task completion, author-written boilerplate, wrong assumptions, and required documentation lookups. Compare Python/YAML equivalents and an Airflow/Dagster solution to the same semantic workload. Set numerical usability acceptance thresholds before the study; do not manufacture them from favorable results afterward. A feature requiring repeated user-authored lifecycle or cursor code fails the intended abstraction even when the underlying engine can technically execute it.

## 12. Performance engineering without weakened semantics

### 12.1 Preserve the approved budgets

These are existing target directions, not measurements produced here. Keep their exact qualification boundaries and register the remaining machine/profile/statistical details before confirmation. [B1, D23.3]

| Existing target | Required bound |
|---|---|
| Warm fresh-process native help/version | p95 ≤50 ms |
| Unchanged stored 10,000-node / 20,000-edge plan | p95 ≤250 ms |
| Coordinator on the specified 100-node fixture | Peak RSS ≤50 MiB; workers measured separately |
| Coordinator handoff growth, 1 MiB versus 5 GiB | RSS delta ≤16 MiB |
| Million-item mapped-work lifecycle | Coordinator RSS ≤512 MiB |
| Compressed native binary plus thin SDK | ≤40 MiB; ≤80 MiB including bundled web assets |

Add asset-enabled profiles without diluting task-only coverage. Report coordinator, worker, provider, content-storage, and end-to-end costs separately. Do not meet the packaging budget by measuring a build that quietly omits required local capabilities; disclose and qualify separately installed provider/deployment packages.

### 12.2 Concrete algorithm and storage changes

| Path | Recommended implementation | Adversarial performance check |
|---|---|---|
| Definition loading | Captured normalized bundles, interned names, provider/SDK lazy initialization | Help, stored plans, and passive inspection do not import Python or initialize cloud clients |
| Graph planning | Compact forward/reverse adjacency, output-level fingerprints, bounded worklists | Small changes do not scan all historical runs; dense dependencies are reported honestly |
| Partition selection | Interval sets plus indexed sparse coordinate relations; captured membership | Huge theoretical products do not allocate a Cartesian set |
| Mapping invalidation | Forward/inverse relation operators and indexes for window/key overlap | Differential comparison to complete enumeration on bounded fixtures |
| Policy evaluation | Dependency-indexed dirty nodes; persistent due-time/cursor indexes; bounded fixed point | No-change ticks do not reevaluate every partition/policy/history row |
| Publication | Canonical persistent map; install nodes outside transaction; root CAS and delta projections | Updating one leaf does not serialize/re-hash the whole catalog |
| Check execution | Coalesce checks over the same exact snapshot where semantics permit; provider-side SQL | No separate full-table scan for every compatible simple metric when one query suffices |
| Metadata writes | Prepared statements, indexed access, bounded independent-intent batches | No external I/O inside owner transactions; ACK remains after durable commit |
| Observation replay | Indexed/sealed source profiles, bounded reads, three cuts, fair progress | No endless arbitrary-prefix scan presented as change-proportional replay |
| Catalog/UI | Filtered read models, pages, bounded aggregates, lazy graph expansion | Browser does not download a million-node graph to show one asset |
| Dynamic work | Disk-backed sealed expansion and bounded active frontier | Memory scales with active work and pages, not all completed mapped units |
| Runtime limits | One aggregate resource envelope including hidden buffers and tasks | Per-adapter semaphores cannot multiply total memory beyond the parent budget |

Approximate cost claims should state their variables. Initial graph validation remains O(V+E). A sparse update should be proportional to changed nodes/edges and queried coverage, plus indexed lookups—not total historical events. Genuine dense impact and full exports remain large. Persistent-map point updates touch key paths, but content validation, compatibility predicates, and requested output volume still cost real work.

### 12.3 Avoid root-change thrashing

A campaign is longer-lived than one immutable Plan. It can create recorded successor plans for its remaining frontier under preauthorized policy. An unrelated publication does not require blindly resubmitting an already accepted remote job or discarding a valid completed result.

When the head changes, preserve the admitted job's original input/intent identity and collect its result. Before further affected dispatch/publication, create the required successor plan, revalidate its relevant assumptions, and reuse retained computation where eligible. Batching independent publications can reduce overhead, but must retain each intent's receipt and requested-outcome accounting. Never solve contention by ignoring the parent event.

### 12.4 Hardware adaptation and cost controls

Reserve request count and bytes, parsing memory, hash/compression scratch, worker overhead, queued facts, disk staging, and retained-reader pressure under one budget. CPU availability should reflect affinity and quotas; advertised host cores are not always usable cores. Keep scalar/baseline paths and qualify architecture-specific optimization separately. Preserve the baseline's platform-specific filesystem, supervisor, and permission witnesses. [B1, D23]

Provider operations must respect both concurrency and rate. A pool limiting running jobs does not cap status-poll requests per second. Use persisted token/rate state, bounded exponential backoff, fair polling, and deadlines. Measure provider RPC amplification and expensive metadata queries as part of performance, not only Rust CPU time.

### 12.5 Storage authority and long readers

Keep SQLite as the local transactional metadata candidate and immutable files as managed content. Its WAL mode allows readers alongside a writer but depends on same-host shared memory; it is not a network-filesystem shared-workspace protocol. Checkpointing and long reader lifetimes affect the operational profile. [R27, R28]

Use guarded, finite read cuts for reports. Materialize durable snapshot references for long exports rather than retaining an unbounded database read transaction while streaming a large report over a slow client. The read model must remain tied to its authoritative fact cut and projector version.

### 12.6 New benchmark families

Register tests for no-change asset maintenance, one-partition correction, many overlapping windows, sparse three-or-more-dimensional domains, positive policy closure, deliberate negative-cycle rejection, million-partition catalog paging, one-leaf and release-group publication, metadata history growth, retained-reader/GC pressure, bursty outbox replay, poison-source fairness, remote no-op reconciliation, and branch cleanup.

Freeze exact acceptance profiles before confirmation. Run low-core/low-memory, quota-limited, target architecture, cold/warm startup, and high-latency storage/provider regimes. Use the baseline oracle and essential evidence in both reference and optimized measurements. A faster inner loop obtained by omitting validation, durable intent, fsync, or cleanup is not a valid improvement.

## 13. Finite operation, portability, and coordination

### 13.1 A bounded reconciliation pass

One invocation should acquire its permitted authority, load the applicable fact cut, ingest bounded observations, reconcile existing native/remote work, evaluate due policies, create durable demands/plans, admit bounded work, evaluate checks/publication, persist remaining work and next wake conditions, and exit after all local workers are stopped/reaped.

Interleave these activities fairly; do not process the entire observation backlog before admitting urgent existing work. Retain next work, not a live stack. Large campaigns advance through successive finite passes. Required pending work remains visible when the invocation ends.

### 13.2 Deliver wake integrations, not instructions to write a daemon

Provide explicit install/export commands for supported OS schedulers and documented CI/event-to-command recipes. Installing a recurring trigger is an operator action, not a side effect of ordinary `run`, `plan`, or inspection. The generated invocation uses the same bounded `tick`/reconciliation path.

Expose configured wake source, last invocation, oldest pending demand, next due time, and observation lag. Continuous alerts and scheduling guarantees are conditional on that wake source remaining available. The system cannot detect an overdue job while no observer runs. A latency objective must account for wake interval, admission delay, and provider observation delay.

A resident service can be an optional convenience wrapper that repeatedly invokes the same finite loop, not a separate scheduler with different semantics. The product's useful capabilities should not require that wrapper.

### 13.3 Recommended portable full-release profile

For replaceable CI runners and cross-host continuation, choose **an optional PostgreSQL-backed authoritative metadata profile**, with immutable content in an explicitly selected durable store. Keep local SQLite as the default. This is a proposed scope/architecture amendment, not a claim that the existing baseline already approves this profile.

The portable store implements the same owner transaction, receipt, snapshot, effect-intent, and projection contracts. One active logical owner per workspace remains the scheduling authority. Do not add distributed worker stealing or multi-leader execution.

Intent and permission must be durable in this selected shared authority before dispatch. Accepted outcomes must cross its durability barrier before acknowledgment. Local caches are disposable read acceleration, not asynchronously synchronized authoritative SQLite copies. This directly addresses the pre-dispatch requirement already stated in D24. [B1, D24]

Choose this over “upload a local snapshot at exit”: the latter loses intentions when a runner dies after dispatch. Choose it over inventing a complete object-store-only transactional coordinator for this release: that would require implementing and qualifying transactions, ownership, recovery, compaction, and conflict semantics that a supported transactional store already supplies. Object storage remains appropriate for immutable content and observation segments. Conditional object writes alone do not create a cross-object or remote-effect transaction. [R21]

### 13.4 Fencing has an external limit

The metadata store uses a qualified owner-generation/lease or session-ownership protocol. Every mutation checks the current generation. Loss of ownership prohibits new authorized dispatch and native commits by the old owner.

But a database token cannot stop an external request already issued by the old owner. On takeover, reconcile dispatch-possible intents and preserve reservations before conflicting work is admitted. Strong portable repetition requires the provider's qualified idempotency/fencing/lookup contract within its validity period. Unresolvable opaque effects remain uncertain and may require explicit intervention.

Do not resurrect local PID identities, live permissions, or open transactions on another host. Backup restore still creates a new inactive incarnation. Portable continuation and archival restore are different operations with different authorization and recovery rules.

### 13.5 Concurrency scope must be explicit

Local workspace pools are enforced by its single authority. Shared pools can be provided within the qualified shared transactional profile, with allocation and native intent in the same authoritative transaction where possible. Provider-enforced quotas are a separate declared mechanism.

Two independent local SQLite workspaces cannot truthfully enforce one global limit by keeping separate counters. Do not advertise cross-store atomic reservations without a qualified allocator/protocol. Shared coordination is an optional deployment capability, not a mandatory local dependency and not a reason to create a distributed scheduler.

Priority, weighted resource units, aging/fairness, and rate limits are required full-release controls. Preserve deterministic tie-breaks and no-starvation witnesses. Priority does not imply preemption; cancellation/preemption of external work needs its own qualified capability.

## 14. Catalog, operational lifecycle, security, and governance

### 14.1 One operational model in CLI and browser

Provide asset discovery/search, owners/tags/descriptions, partition coverage, materialization history, schema and metric history, task timelines, checks, lineage, policy explanations, selected repair scope, remote-job state, releases, and unresolved cleanup/effect incidents.

Use the existing on-demand read-only browser and CLI projections. An asset view links to its producer attempt; a task view links to the products it affected. Column lineage is integration-supplied or explicitly declared with provenance. Opaque SQL and dynamic code must not create false claims of complete column lineage.

Every view should expose an as-of fact cut and observation lag. A catalog is not a fresh warehouse scan by default. Source discovery is an explicit bounded capability with clearly identified costs and permissions.

### 14.2 Alerts and metrics

Implement alert decisions over retained health/demand state and an outbox for delivery. Cover overdue data, failed required checks, run/automation failures, stalled observation import, unresolved submissions, exhausted capacity, and cleanup obligations—not only exceptions thrown by task code.

Retain transition identity, deduplication and suppression scope, escalation policy, and a link to the evidence/reason trace. A notification timeout is not proof that no message was delivered. The driver must declare its repetition semantics.

Collect duration, queue time, retries, reuse, checks, publication latency, provider requests, observed spend, and attribution quality. Use estimated cost only when labeled. A missing billing integration is not zero cost. Optional metrics must not overwhelm the essential evidence path or force expensive analysis on every tick.

### 14.3 Retention is part of data usability

Coordinate managed-content retention with publication roots, active plans, evidence subjects, campaigns, and reader pins. For external data, record retention guarantees/expiry and reconcile availability; Rustflow does not own source deletion merely because it observed the object.

Expired content makes a result unavailable and blocks reproducibility claims. Erasing retained sensitive material leaves an explicit capability-limited history under the existing erasure policy, not a fabricated replay guarantee. Cleanup and retention jobs are ordinary finite work with durable effects and uncertainty handling.

### 14.4 Branch and environment isolation

Use explicit logical scope → physical resource mappings and separate least-privilege credential references. A branch profile should default to isolated staging schemas/paths and a production-write prohibition. Enforce restrictions through provider permissions and the supported execution boundary; a friendly resource name alone cannot constrain arbitrary trusted Python with broad credentials.

Promotion records the exact definition, environment, contract, input/publication policy, and intended target scope. Do not promote by silently pointing production to a mutable branch table or by treating code isolation as data isolation. Cleanup of branch resources is retained as a durable obligation.

### 14.5 Security must survive richer metadata

Preserve strict YAML, bounded typed values, explicit trust for Python construction, private worker credentials, path/URI scope checks, and passive schema references. Imported metadata, SQL text, logs, rich links, and column descriptions are untrusted display content; sanitize browser rendering and cap their size.

Pin schema/capability versions locally. Do not fetch arbitrary `_schemaURL` content, execute strings from events, install a provider named by an observation, or deserialize arbitrary callback objects. Namespace collisions or stale credentials cannot be resolved by guessing an account from its display name.

The local product's audit trail and approvals remain useful without implementing a universal identity platform. Team SSO/SCIM and organizational RBAC can integrate through an explicitly scoped optional control layer; they must not replace provider/OS permissions or silently add a public control API to the baseline. This report recommends full operational DataOps semantics, not cloning every proprietary enterprise administration feature.

## 15. Exact baseline and implementation changes

### 15.1 Proposed normative amendments

The following IDs are proposed by this report; they are not existing source requirement IDs. Register them in an approved additive amendment and map them to the unchanged source requirements. Do not silently rewrite frozen TRS rows, old identity bytes, or prior qualification receipts.

| Change ID | Normative change | Primary baseline sections | Required negative witness |
|---|---|---|---|
| RF-DA-01 | Native AssetKey, scoped bindings, definition and materialization identity | D03, D04 | Rename producer/physical location without losing logical identity or overriding fingerprint changes |
| RF-DA-02 | Task-only, asset-only, mixed, external and virtual modes | D04, D05 | No phantom producer or mandatory catalog requirement for ordinary tasks |
| RF-DA-03 | Many-to-many producer graphs and subset/effect footprints | D04, D05, D12 | Selecting one output cannot conceal writes to another |
| RF-DA-04 | Exact asset input references and release-bound reads | D03, D05, D10 | Expired snapshot cannot be silently replaced by latest |
| RF-DA-05 | Dynamic/sparse multidimensional domains and membership history | D13 | New member invalidates stale completeness evidence |
| RF-DA-06 | Full mapping algebra, inverse impact, lagged state dependencies | D05, D13 | Logical self-edge does not incorrectly reject an acyclic date chain |
| RF-DA-07 | Complete bounded dynamic-map/zip/filter/reduce/group library | D04, D05, D09 | Late duplicate or oversized product cannot dispatch conflicting work |
| RF-DA-08 | Typed temporal/event/Boolean/correlation policy AST | D03, D09, D13 | Cross-period events and UNKNOWN do not satisfy readiness |
| RF-DA-09 | Stable demands and transactional cursor/decision/outbox | D07, D09, D13 | Crash cannot advance input past an unrecorded request |
| RF-DA-10 | Expanded explicit trigger library and durable lifecycle scopes | D09, D12 | Teardown success cannot hide failed production; uncertainty cannot trigger unsafe cleanup |
| RF-DA-11 | Multi-subject checks, built-in data contracts and contextual evidence reuse | D03, D11, D13 | Missing result or stale secondary subject cannot pass |
| RF-DA-12 | Event-time freshness/completeness and orthogonal health | D13, D16 | Recent materialization alone cannot establish complete fresh coverage |
| RF-DA-13 | Asset bindings, explicit partial publication, release groups under one root | D07, D11 | Disjoint-write merge cannot bypass shared invariant |
| RF-DA-14 | Versioned canonical persistent publication map | D03, D07, D10, D11, D23 | Insertion order cannot change logical-map identity; GC cannot collect shared live nodes |
| RF-DA-15 | Durable backfill/repair campaigns and code/input policies | D05, D09, D13 | Resume cannot change captured target membership or original-input mode |
| RF-DA-16 | Independent-job lifecycle becomes qualified full-release capability | D12, D24.1 | Lost handle cannot cause blind new submission; CLI exit cannot free running-job capacity |
| RF-DA-17 | Separated provider data/check/publication capability contracts | D06, D12, D24 | In-place write cannot advertise protected previous output |
| RF-DA-18 | First-party SQL/dbt/object/remote recipes and schema-aware imports | D04, D06, D12 | Manifest-only model cannot be recorded as executed |
| RF-DA-19 | Preserve and qualify local/object observation replay profiles | D22 | RunId dedup, incomplete scan, conflicting event, or redacted source cannot become false complete evidence |
| RF-DA-20 | Weighted pools, priorities/fairness, rate controls and durable remote reservations | D09, D24 | Restart cannot over-admit or reset consumed budgets |
| RF-DA-21 | Explainable asset/task catalog, metrics, health and finite alert outbox | D06, D16, D22 | Stale observation cannot display unqualified current health |
| RF-DA-22 | Shipped wake integration and explicit finite liveness contract | D06, D09, D13 | Pending work cannot disappear on clean invocation exit |
| RF-DA-23 | Optional portable shared transactional profile, distinct from backup restore | D07, D14, D24.2 | Crash after dispatch but before exit cannot lose authoritative intent |
| RF-DA-24 | Full-release usability, differential/fault/performance qualification | D17–D21, D23 | Feature presence alone cannot close a workload without end-to-end evidence |

Promote B05/B06's necessary observation, independent-job, successor-map, and selected portable-store contracts through explicit decisions. The old conditional tracks are useful investigation history, not justification to call the proposed full release complete while its central DataOps workflows remain unqualified.

### 15.2 Proposed module-level implementation map

These paths extend the architecture's proposed repository layout. They must be reconciled against the real source tree during repository inventory; they are not assertions that these files already exist.

| Responsibility | Proposed placement |
|---|---|
| Stable asset/partition/release/demand records and IDs | `crates/flow-model/src/{asset,partition,policy,release,demand}.rs` |
| Provider capability and typed data/job references | `crates/flow-model/src/{capability,external_ref}.rs` |
| Asset/producer normalization and unified selection | `crates/flow-core/src/{normalize,selection}/` |
| Partition relation algebra and inverse impact | `crates/flow-core/src/partition/` |
| Policy AST validation, stratification, full oracle and incremental evaluation | `crates/flow-core/src/policy/` |
| Input resolution, demand planning, shared execution groups and campaign lowering | `crates/flow-core/src/planning/` |
| Shared check/readiness/publication evidence evaluation | `crates/flow-core/src/evidence/` |
| Persistent-map encoding, guarded roots and transactional indexes | `crates/flow-store/src/{publication_map,publication,projections}/` |
| Cursor/demand/outbox/campaign transactions | `crates/flow-store/src/{automation,campaign,outbox}/` |
| Optional shared transactional metadata backend | `crates/flow-store/src/postgres/` through the same store contracts |
| Python/YAML/component normalization | `python/flow_sdk/` and `crates/flow-frontends/src/` |
| Job/data/publish adapter implementations and cleanup delivery | `crates/flow-runtime/src/{jobs,data,publish,cleanup}/` |
| Bounded observation readers/projector integration | Existing proposed `crates/flow-runtime/src/observation/source.rs` and pure projector |
| Asset/task read models and explanations | `crates/flow-inspect/src/{assets,coverage,lineage,explain}/` |
| User commands and wake integration composition | `crates/flow-cli/src/` |
| Read-only browser views | `web/assets/`, using the same projection/selection contracts |

Keep pure code free of direct clock, filesystem, network, random, or subprocess access. Providers return observations and proposed effects; they do not mutate the metadata store directly. Python workers cannot acquire publication authority. The CLI is composition, not a second implementation of policy semantics.

### 15.3 Record/schema/storage changes

Extend `schemas/record-domains.json`, `records.schema.json`, worker envelopes, and payload contracts with explicitly registered revisions. Add schema families for asset definitions, partition relations, policy ASTs, publication snapshots/release groups, provider capabilities, and campaigns. Generate frontend validation and documentation from the chosen canonical schema contracts where practical.

The authoritative store needs durable facts/receipts for asset definitions and bindings, materializations, domain membership revisions, policy evaluations/state, demands, campaigns, outbox intents, cleanup obligations, and publication roots. Existing effect, check, attempt, and acceptance records are extended/referenced rather than duplicated.

Derived tables/indexes should include asset-partition current binding, upstream consumption by exact reference, interval/key mapping lookup, check evidence eligibility, dirty policy nodes, due demands/deadlines, campaign progress, unresolved jobs, and pending cleanup/outbox. Every index carries its projector/version cut and is rebuildable. A materialized index must not claim completeness beyond its committed projection cut.

Update the finite-limit catalog for AST size/depth, correlation keys, mapping expansion, domain snapshots, release membership, provider response bodies, query/result bounds, outbox backlog, catalog pages, and shared-map traversal. Boundedness includes both individual objects and aggregate work per invocation.

### 15.4 Documentation and evidence artifacts to amend together

Update the TDD/architecture ADRs, amendments register, requirement/acceptance traceability, task ledger, schema/domain registry, operational profiles, benchmark catalog, compatibility matrix, and user runbooks as one reviewed change set. The normalized machine-readable projections remain indexes of the normative contracts, not a competing specification.

A changed publication identity, new store profile, or new trigger semantics requires golden compatibility fixtures and explicit support boundaries. Because the supplied archive is a preimplementation baseline, do not fabricate migrations from fictional released installations. Implement compatibility/migration only for formats actually declared supported, while preserving the retained baseline artifacts for audit.

## 16. Qualification: what would establish that this design works

### 16.1 Evidence ladder

| Level | Evidence | What it does not establish |
|---|---|---|
| E0 | Independent reference models and bounded counterexamples | Rust implementation, storage durability, provider behavior or speed |
| E1 | Native unit/property/differential tests | End-to-end crash recovery or external contracts by themselves |
| E2 | Process/transaction/filesystem failpoint and restart tests | Provider guarantees on a different endpoint/configuration |
| E3 | Exact provider/OS/store integration qualification | Generality to untested services or platforms |
| E4 | Full workload journeys, usability study, performance confirmation, release artifact audit | Universal parity or superiority across all workloads |

This report supplies E0 evidence only. The existing baseline remains explicit about NOT_RUN product qualification. Do not promote documentation validation or fake-service tests to E3/E4 claims.

### 16.2 Required adversarial cases

Test at least the following families, using the registered full-release profiles:

| Family | Adversarial stimulus | Required observation |
|---|---|---|
| Identity | Task/asset rename; Unicode collision; schema change; provider alias conflict | Stable logical continuity does not override changed semantic identity |
| Publication | Two plans against one root; lost ACK; identical-content rollback | One winner; replay returns original receipt; old event remains stale |
| Contract consistency | Disjoint writes with shared invariant; new required member; expired evidence | Successor revalidation catches write skew and membership phantoms |
| External visibility | Job overwrites live table before failing a check | Report weaker in-place guarantee; never claim previous content is protected |
| Candidate gates | Check reads unpublished data; intra-group downstream work | No circular acceptance dependency; internal gate capability truthfully qualified |
| Event handling | Duplicates, out-of-order arrivals, missing predecessor, poison object | No lost demand, false freshness, runId-level event collapse, or starvation |
| Policy | Persistent TRUE, UNKNOWN under negation, simultaneous latch/reset, negative recursion | Stable bounded demand; explicit uncertainty; deterministic state; reject ill-founded policy |
| Partition mapping | DST folds/gaps, new tenants, rolling windows, lagged self-edge | Correct captured intervals and dependency closure without invented tuples |
| Dynamic work | Last-page duplicate, huge product, empty/filter-only expansion, collection ordering | Validate before dispatch; bounded memory; explicit absence/skip semantics |
| Checks | Missing test output, cross-subject change, stale source snapshot, sampling | Required evidence fails closed; scope/uncertainty remain visible |
| Remote jobs | Lost submit/cancel response, token expiry, job runs after CLI exits | Reconcile original intent; retain reservation/uncertainty; no blind duplicate |
| Cleanup | Setup partially applies then coordinator dies | Durable owned-resource obligation; no destructive guessed cleanup |
| Portable state | Runner dies after permission/dispatch, old owner continues, network partition | Shared intent exists; stale native commits fenced; external ambiguity remains explicit |
| Retention | Reader held during GC, shared tree nodes, provider expiry, erasure | No live-content deletion or fabricated replayability |
| Resources | Restart under priority load; oversized memory/body; rate burst | Persisted fairness and budgets; no hidden over-admission |
| Frontends | Equivalent Python/YAML; unknown fields; injected schema URL; stale component lock | Equivalent normalized meaning or explicit rejection, never runtime eval fallback |
| Inspection | Huge catalog; stale projection; malicious metadata | Bounded paged rendering, as-of state, safe display |

Crashes should be injected around every native intent, provider call, result installation, evidence commit, root update, and ACK boundary. Include permission denial, disk exhaustion, truncated source objects, interrupted cleanup, and source deletion. Check outcomes against an independently observable durable fake service and then the actual provider contract.

### 16.3 Differential and property tests

Compare the optimized planner, incremental policy evaluator, coverage index, inverse mapping, and catalog projections against simple full-recompute oracles on bounded randomized and exhaustive cases. Compare not only selected tasks but exact input references, readiness classes, reason codes, demand identities, and publication eligibility.

For the persistent map, test deterministic roots across permutations/batchings, explicit domain separation, corrupt-child rejection, collision handling, GC liveness, and canonical export equality. For resource allocation, test all-or-none reservations and fairness across restarts. For source replay, test every relevant event-order permutation and retained gap condition.

### 16.4 The central end-to-end release journey

Start with an independently produced `raw_orders` asset. A remote job produces `clean_orders`, and a local/remote transformation produces partitioned `daily_revenue`. A release couples revenue and a reconciliation report. Change one historical source partition, including its schema/check policy where relevant.

Rustflow must identify affected consumers using exact or explicitly conservative lineage, explain the closure, preserve unrelated results, submit only justified work, survive lost submit responses and clean invocation exits, check exact candidate versions, retain the old release on candidate rejection where storage supports it, and publish a coherent successful release through one acceptance event.

Then introduce a dynamic tenant and a simultaneous independent repair; invalidate a check; expire a remote snapshot; restart during cleanup; and repeat the experiment in task-only, asset-oriented, and mixed authoring forms. These are variations of the same semantics, not separate implementations.

### 16.5 Reference-model results produced for this report

`reference_models.py` ran **15 tests with 0 failures and 0 errors**. Its bounded probes covered 27 three-valued truth triples, 81 four-partition truth vectors, 4,650 reverse-window comparisons, two competing-publication orders, and 1,000 repeated evaluations of one persistent condition.

The probes confirmed concrete counterexamples to write-only publication merging, incomplete membership validation, separate cursor/dispatch commits, response-only remote outcome inference, uncorrelated per-asset event joins, and unconditional rejection of logical asset self-dependencies. The accompanying `reference_results.json` contains the machine-readable result and explicit limitations.

These small models do not validate the proposed persistent-tree implementation, PostgreSQL ownership protocol, actual provider idempotency, kernel process supervision, filesystem atomicity, or any performance target. Their role is to make dangerous semantic assumptions falsifiable before implementation.

## 17. Trade-offs and boundaries that must remain visible

**The design is not free.** A unified data model adds metadata, indexes, validation, compatibility work, and user concepts. Strong publication requires staged/retained physical data, which can increase storage and warehouse cost. Remote guarantees vary by provider. Portable operation adds optional infrastructure and a second qualified store implementation.

The answer is not to drop essential semantics for a smaller first release. It is to expose cheap common paths, keep optional capabilities out of unrelated startup paths, provide complete built-in workflows, and qualify the expensive boundaries honestly.

A logically immutable external reference can point to expired or externally changed data. A successful worker can leave invalid data. A healthy old publication can coexist with a failed refresh. An idempotent job submission can contain non-idempotent application work. A fenced metadata writer cannot retroactively stop an external request. A finite command cannot deliver alerts while nothing invokes it. These distinctions are product semantics, not footnotes to erase for a simpler marketing story.

The architecture should not promise universal superior speed, zero boilerplate for arbitrary custom services, instantaneous global consistency, full SQL lineage from opaque code, or complete equivalence to every Airflow/Dagster integration. It should promise a precise supported workload and capability matrix, with understandable defaults and evidence for every advertised guarantee.

## 18. Implementation dependency order—all within the full release

**Workstream A: normative model and compatibility.** Register asset/partition/policy/release/provider records, publication-map identity, trigger semantics, and local/portable scope. Update golden identities and the authoritative amendment/traceability package.

**Workstream B: pure semantics and test oracles.** Implement normalization, producer selection, sparse mapping, candidate/input resolution, check scopes, policy AST evaluation/stratification, demand identity, and publication validity. Establish straightforward oracles before optimizing.

**Workstream C: authoritative storage and recovery.** Implement durable facts/receipts, persistent maps, projections, campaigns, outbox and cleanup obligations, schema changes, retention roots, and selected store profiles. Qualify owner transactions and failpoints before connecting strong provider claims.

**Workstream D: runtime and provider paths.** Extend admission/priority/rate behavior; deliver job/data/publisher capabilities; build first-party SQL/dbt/object/remote packages; qualify independent lifecycle and staged publication against real endpoints.

**Workstream E: authoring and operational experience.** Deliver Python/YAML parity, shipped components/profiles, selection/explanations, catalog/coverage/lineage views, alert routing, wake integration, branch isolation and runbooks. Run usability studies while errors and terminology can still be corrected.

**Workstream F: integrated optimization and confirmation.** Run the workload journeys and full platform/provider matrix; compare optimized and reference results; tune measured bottlenecks; confirm existing and new performance profiles; audit packaging and compatibility.

These workstreams can overlap when their contracts are stable. None permits declaring the proposed full release complete with core mapping, policy, remote-lifecycle, or publication semantics left as a user-written workaround. Repository inspection and real implementation facts determine the actual task order; the report does not infer progress from an unrelated session name.

## 19. Final recommendation

Proceed with the expanded direction. The existing architecture is a suitable foundation precisely because it already separates execution, results, evidence, acceptance, and observations. Preserve those boundaries and make enduring data products explicit within them.

The strongest product position is not “Dagster without a daemon” or “Airflow rewritten in Rust.” It is **an orchestration system that makes data identity, eligibility, publication, and repair precise while supporting ordinary task workflows and finite operation naturally**.

The full release should be judged by whether engineers can author and operate the workload matrix without writing orchestration infrastructure—and whether the system maintains its guarantees under crashes, ambiguous external outcomes, large histories, and modest hardware. A larger catalog of feature names is not a substitute for that evidence.

## 20. Reference register and follow-up investigation

All external references below are primary documentation inspected for this report. Documentation changes; retain/pin the exact API, artifact schema, store and provider contract when implementing. URLs are supplied for follow-up investigation. Reference summaries are deliberately narrow; the recommendations in this report are new Rustflow design proposals, not claims that the referenced products implement them.

### Baseline sources

**B1 — `TDD_FINAL.md`, LOCALFLOW-TDD 1.1-review-final, 2026-10-16.** Extracted from the nested `Rustflow_TDD_FINAL_2026-10-16_COMPLETE.zip` in the supplied `Rust flow.zip`. SHA-256: `6c7a02b2303395875f5751245f0dbb5cfc22922a52b308e9d3d84f8fd1643a43`. Follow D00 for authority/status; D01 for module boundaries; D03–D05 for identity/authoring/planning; D07/D09 for transactions/reduction; D11–D13 for acceptance/effects/partitions; D22–D24 for observations/performance/independent jobs.

**B2 — Retained controlling documents.** `authority/trs/TRS_FINAL.md`; `authority/architecture/ARCHITECTURE_FINAL.md`; `authority/performance/01_OPERATOR_DECISIONS.md`; `authority/performance/RUSTFLOW_PERFORMANCE_DESIGN.md`; `supporting/amendments/AMENDMENTS_FINAL.md`; `STATUS_FINAL.md`; `todo_FINAL.md`. Consult before changing an oracle, requirement state, supported scope, numerical budget, or compatibility promise. Exact available file hashes are included in the package's baseline audit.

**B3 — Supplied Dagster analysis.** `Pasted text(20261019-043502).txt`. It provides the earlier capability proposal and optional-native-asset direction. Its recommendations are not themselves implementation or qualification evidence. This report rechecked the most consequential comparison claims against primary sources rather than treating the earlier response as authority.

### Asset modeling, automation, and developer experience

**R01 — Dagster: Graph-backed assets.** https://dagster.io/docs/guides/build/assets/graph-backed-assets  
Investigate producer graphs, internal op boundaries, multi-output behavior, and subset execution.

**R02 — Dagster: dbt integration reference.** https://dagster.io/docs/integrations/libraries/dbt/reference  
Investigate manifest preparation, model selection, test mapping, and metadata translation; qualify the selected engine/adapter combination.

**R03 — dbt: contract configuration.** https://docs.getdbt.com/reference/resource-configs/contract  
Investigate materialization/platform restrictions and the exact scope of schema/constraint enforcement.

**R04 — Dagster: Partitioning assets.** https://dagster.io/docs/guides/build/partitions-and-backfills/partitioning-assets  
Investigate static, time, dynamic, and multidimensional modeling; distinguish current product guidance from a mathematical limit on Rustflow's partition algebra.

**R05 — Dagster: Dependencies between partitioned assets.** https://dagster.io/docs/guides/build/partitions-and-backfills/defining-dependencies-between-partitioned-assets  
Investigate mappings, temporal overlap, historical dependence, and documented extension limitations.

**R06 — Airflow: Dynamic task mapping.** https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html  
Investigate mapped groups, zip/product/filter/reduce behavior, stable work identity, and separate expansion/concurrency bounds.

**R07 — Airflow: Dags.** https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html  
Investigate branching joins, trigger predicates, and past-run dependencies. Do not import mutable-DAG removed-state behavior into frozen plans without a deliberate contract.

**R08 — Airflow: Setup and teardown.** https://airflow.apache.org/docs/apache-airflow/stable/howto/setup-and-teardown.html  
Investigate lifecycle scopes and the distinction between cleanup status and production success.

**R09 — Airflow: Asset-aware scheduling.** https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html  
Investigate multi-asset conditions and coalesced event behavior; establish explicit partition/cohort correlation for Rustflow.

**R10 — Airflow: Timetables.** https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html  
Investigate combined time/asset triggers and their relationship to logical intervals.

**R11 — Dagster: Automation condition reference.** https://dagster.io/docs/guides/automate/declarative-automation/automation-condition-reference  
Investigate event/status differences, `newly_true`, `since`, quantifiers, and context-dependent predicates. This is a semantic reference, not an endorsement of undocumented production invocation paths.

**R12 — Airflow: Event-driven scheduling.** https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/event-scheduling.html  
Investigate persistent-trigger rescheduling hazards and discrete-event trigger design.

**R13 — Dagster: Asset checks API.** https://dagster.io/docs/api/dagster/asset-checks  
Investigate blocking semantics, missing-result behavior, additional subjects, multi-asset enforcement, and partition restrictions.

**R14 — Airflow: Backfill.** https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html  
Investigate reprocessing selection, concurrency, ordering, and dry-run behavior.

**R15 — Dagster: Backfilling data.** https://dagster.io/docs/guides/build/partitions-and-backfills/backfilling-data  
Investigate partition-range execution and range-aware implementation requirements.

**R18 — Airflow: Best practices.** https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html  
Investigate repeated definition-loading cost and top-level network/database/import work.

**R23 — dbt: Manifest JSON file.** https://docs.getdbt.com/reference/artifacts/manifest-json  
Investigate complete-project graph content, actual executed-node distinction, and manifest-schema versioning.

**R26 — Dagster: Adding component definitions.** https://dagster.io/docs/guides/build/components/building-pipelines-with-components/adding-component-definitions  
Investigate declarative reusable authoring and typed configuration rather than user-written runtime scaffolding.

### Provider identity, publication, and storage

**R16 — Databricks: Create and trigger a one-time run.** https://docs.databricks.com/api/jobs/v2/submit-run  
Investigate exact idempotency-token semantics, existing-run recovery, deletion/error handling, cancellation, and destination scope. Do not generalize submission deduplication to application effects.

**R17 — Apache Iceberg: Branching and tagging.** https://iceberg.apache.org/docs/latest/branching/  
Investigate audit branches, fast-forward publication, retention and the different schema behavior of branch versus snapshot/tag reads.

**R19 — Apache Iceberg: Reliability.** https://iceberg.apache.org/docs/latest/reliability/  
Investigate structurally shared snapshot metadata, atomic table commits, and assumption validation on optimistic retry. Table guarantees are not generic cross-store release transactions.

**R20 — PostgreSQL: Snapshot synchronization functions.** https://www.postgresql.org/docs/current/functions-admin.html#FUNCTIONS-SNAPSHOT-SYNCHRONIZATION  
Investigate the exporting transaction's lifetime and the difference between a transaction snapshot and a durable replayable dataset.

**R21 — Amazon S3: Conditional writes.** https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html  
Investigate exact conditional-operation outcomes and conflict handling; do not infer a transaction spanning arbitrary objects or services.

**R22 — Amazon S3 API: Object.** https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html  
Investigate ETag meaning, including cases where it is not a content MD5.

**R24 — DuckDB: Concurrency.** https://duckdb.org/docs/current/connect/concurrency  
Investigate supported process/write ownership for the chosen local SQL execution profile rather than assuming a shared writable file behaves like a server database.

**R25 — OpenLineage: Object model.** https://openlineage.io/docs/spec/object-model/  
Investigate Job/Run/Dataset identity, multiple events per run, physical dataset naming, parent correlation, and optional version facets.

**R27 — SQLite: Write-ahead logging.** https://www.sqlite.org/wal.html  
Investigate same-host requirements, writer/readers, checkpoint behavior and filesystem qualification.

**R28 — SQLite: Isolation.** https://www.sqlite.org/isolation.html  
Investigate transaction isolation and writer serialization; remember that an application plan evaluated outside a transaction still needs its explicit stale-plan guards.

### Follow-up priorities

The highest-value next investigations are implementation-specific: canonical persistent-map format and retention proofs; full policy/correlation state-machine semantics; staged dbt execution on the selected warehouses; real provider response-loss/cancel/expiry behavior; local and portable owner/fencing qualification; and no-change/one-partition performance under large retained histories. These are release evidence obligations, not reasons to cut the proposed scope to a limited first version.
