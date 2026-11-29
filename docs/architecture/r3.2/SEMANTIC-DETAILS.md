# RustFlow v2 semantic coverage review

Reviewed 2026-11-29. This is a source-and-design review, not a native execution or compatibility certification. The companion `concept-coverage.csv` maps every one of the 142 table entries in the supplied concepts file: 122 named concepts, APIs, conditions and integrations; 17 capability summaries; and 3 primitive categories.

## Revision 3.2 reading note

This detailed review preserves the supplied v2 inventory classifications. Current additions and refinements are authoritative in REVISED-PLAN.md, PROTOCOLS.md and WORKFLOW-CASE-STUDY.md: evidence-based gates/history, explicit empty coverage, schema history, independent capture/consumption, ordered partitions, and durable once-only/manual recovery policies. CONCEPT-COVERAGE.csv now maps these additions without changing its 142 original inventory rows. Shared coordination is PostgreSQL; local coordination is SQLite; S3 is artifact/history storage. WORKER-PLACEMENT.md adds task/group worker capabilities and optional stable assignment; these are execution policies, not asset ownership or lineage semantics.

## Recommendation

Keep the v2 direction and make the data contract executable through explicit public operations and acceptance cases. **Tasks remain the sole unit that executes. Assets and asset partitions are first-class identities used to request work, bind inputs, record materializations, evaluate readiness and explain lineage.** A sensor, a check, a scanner, a compaction and an ingestion all execute ordinary tasks. Flows compose them; campaigns remember work; semantic results explain what happened. None needs a second worker lifecycle.

The existing v2 contract already states most of the difficult boundaries correctly. It distinguishes actual task results from requested asset coverage, plans from actual reads, materialization from validation, accepted visibility from direct external writes, and retries from several kinds of continuation. Do not replace these distinctions with one `success` flag or reduce assets to decorative metadata. [P1 §§7–9; P2; P3 DEC23–DEC35]

The attached Dagster list should be treated as a **semantic coverage checklist**, not a demand to reproduce each Python class. Asset decorators, graph assets, multi-assets, Boolean checks, sensors and component factories can lower to a small common model. Semantic parity means users can express the relevant behavior and obtain dependable state/history. It does not mean identical decorator names, inheritance, defaults, latest-partition heuristics or storage-service interfaces.

The CSV classifies the 122 substantive entries as 42 already covered in the v2 design, 53 needing a more concrete contract, and 27 suitable for adapters or authoring conveniences. Its remaining 20 rows cross-reference the attachment's summary categories. These are review classifications of proposed requirements, not implementation completeness percentages.

## 1. What is covered, what must become concrete

| Domain | V2 already gets right | Required refinement |
|---|---|---|
| Execution/composition | Task/run/attempt distinction; ordinary functions; remote handles; explicit deferral | Public failed-run continuation and arbitrary selection plus descendants; durable retry timing; dynamic-map identity and sealing; hook semantics |
| Assets/materializations | Separate logical identities; many-to-many bindings; truthful materializations and observations | Explicit `AssetPartition` identity; multi-asset output completeness/subset rules; per-output dependency provenance; atomic native commit groups |
| Partitions/mappings | Static, time, dynamic and multidimensional semantics; revisioned memberships/mappings; sparse selection | Daily/hourly/**weekly**/monthly behavior, calendars, boundary cases, named mapping algebra, range ordering and multidimensional projection |
| Automation | Evaluator tasks; cursor comparison; catalog changes and deduplicated intents committed together | Composable predicates, evaluation cut, event-delta semantics, in-flight suppression, scope/lookback defaults, status-event ordering and feedback-loop handling |
| Quality/freshness | Exact checked version; severity versus blocking; ordinary success independent of check verdict | Required-check absence policy; check execution failure versus false verdict; observed/source-data time versus materialization time; grouped-check selection |
| Resources/I/O | Resource injection differs from concurrency; destination fencing limitations | Resource initialization/cleanup/dependency lifetime, typed configuration, input/output adapter contract, output write receipt and input-load provenance |
| Metadata/lineage | Origin-aware observations; no lineage authority; unsupported meaning cannot grant readiness | Full OpenLineage event families/facets, explicit lineage edges, column details, ingestion durability, raw retention and reproducible projections |
| Definition generation | Python/YAML converge on native definitions; no competing scheduler | Definition bundles, deterministic merge/collision rules, factories/components, typed config lowering, metadata conventions |
| Operations/UI | Read-only inspection, run/attempt history, finite local versus remote deployment contracts | Static snapshot data source, portable snapshot artifacts, data staleness/cut visibility, stable query model shared with optional live API |
| Integrations | Tools retain their own cursor/graph/interval ownership | Specific supported adapter receipts and recovery recipes for the requested integrations; unsupported capabilities stated per adapter |

This is a gap analysis of the **plan**, not a claim that every listed source feature is missing. The source includes more developed task-level partition work than a global-coordinate summary suggests. The plan itself explicitly labels broader per-asset bindings and batching as proposed. [P3 DEC25, DEC31, DEC36]

## 2. Minimal semantic model

Use independently addressable records, not necessarily separate classes or services:

1. **Task definition and invocation:** executable identity, parameters, dependency edges, execution/effect/retry contract, required resources, and named input/output bindings. An invocation may bind zero, one or many slices.
2. **Asset definition:** stable namespaced key, metadata, logical dependencies, partition-domain reference and optional producer bindings. An external asset has no RustFlow producer requirement.
3. **Asset partition:** `(asset identity, partition-domain revision, canonical coordinate)`. An unpartitioned asset can use an explicit unpartitioned coordinate internally. Do not force users to invent a dummy partition.
4. **Input binding:** logical requirement, mapped selected coordinates, resolved materialization/version/storage references, policy and resolution cut. Record delivered references separately from evidence of actual reads.
5. **Materialization:** event identity, asset partition, originating attempt, output binding, reported data version, storage reference, metadata and per-output provenance. Repeated production of one coordinate creates separate materialization events.
6. **Observation/check:** target and examined version, source, event/observed time, receipt time, typed details; a check additionally records definition, verdict, severity and gating policy.
7. **Run/campaign/evaluation records:** durable requested selection and reason, definition/configuration revisions, decisions, attempts, effect uncertainty, deduplicated work intents and progress.

Separate `materialization_id`, `data_version`, external storage revision and content digest. A new run can produce a new materialization with unchanged logical data. Compaction can change an Iceberg snapshot while preserving logical content. Conversely, a mutable URI can retain its string while its contents change. Version equivalence must be declared by the producer/adapter; the engine must not infer it from names or timestamps. [P2 §§7.2–7.4]

Multiple producers need a deterministic binding: the flow or campaign selects the producer, or admission refuses an unresolved ambiguity. A graph asset is an authoring composition of tasks with an identified production boundary. A multi-asset is one invocation reporting several asset results. Organization groups do not create execution or atomicity boundaries.

## 3. Atomic multi-asset completion

The plan’s buffered-result rule is the correct starting point, but “atomic” needs a precise object.

### Native bookkeeping

Each terminal attempt proposes one bounded outcome batch. The native writer validates the entire required semantic batch, attempt ownership/fence, unique result identities, output permissions, target revisions, required output completeness and referenced evidence. It then records the terminal disposition, accepted materialization/check/observation facts, eligible visibility-pointer changes, campaign progress and any resulting durable intents in one transaction. A rejected required batch cannot leave half of that batch accepted. Retrying the same batch identity and payload returns its receipt; a different payload under the same identity conflicts.

For a task selected to produce assets A and B, the output contract must state one of:

- **Required set:** both selected outputs must be evidenced for the semantic success contract to hold.
- **Subset allowed:** the task may legitimately produce a subset; unreported outputs remain unfilled for this campaign.
- **Explicit progress checkpoints:** separately identified committed subsets can survive later failure, with their own replay and retry rules.

Required output completeness is separate from atomic storage of whichever batch is accepted. A plain task can succeed without a materialization. A materializing task can require complete selected coverage. Optional missing output is not an empty successful materialization. Selecting one member of a non-subsettable producer expands to the entire producer invocation and declares affected sibling outputs in the preview. Dagster’s `can_subset` distinction is a useful semantic precedent; it is not an external database transaction guarantee. [D01]

### External data

The transaction above does not span user code, S3, warehouses and API calls. If A was physically written and the process failed before B or before the native receipt, the external effects can be partial or unknown even though no successful native batch was committed. Preserve that evidence and reconcile before unsafe repeat. A failed quality check cannot undo an earlier table write. [P2 §§7.4–7.6; P1 §8.3]

If users require atomic visibility across A and B, offer an optional release manifest identifying both immutable versions, then atomically switch one supported manifest/pointer or use a destination transaction with stated capabilities. Two independent external pointers are not one atomic release. Even a transactionally updated RustFlow catalog cannot make independent readers of mutable external locations observe a consistent bundle unless their read contract uses that catalog/manifest.

Graph multi-assets with several terminal tasks can be supported without a new executor: record each task outcome normally and, where requested, add a release-group readiness decision over their versions. Do not call that group an all-or-nothing transaction over the tasks’ prior external writes. The current `graph_multi_asset` runbook covers one real shared terminal and explicitly excludes multiple-terminal groups; that limit deserves credit and a separate expansion test. [L03]

## 4. Provenance and readiness

The product needs a small evidence vocabulary in queries and UI:

| Evidence | What it establishes | What it cannot establish alone |
|---|---|---|
| Declared dependency | The definition says output O depends on asset A | Which version was actually read |
| Resolved requirement | The planner chose version/snapshot V for an input | That user code used the supplied reference |
| Supplied reference | The worker received V/reference R | That arbitrary code read V rather than another location |
| Producer assertion | User code or a tool reports reading/writing V | Independent observation of the assertion |
| Instrumented read/write receipt | A named adapter/tool observed a specific operation/version | Complete visibility into uninstrumented code paths |
| Independent check | A chosen predicate passed against a specific target/version at a time | All business correctness or validity of a later version |
| Accepted publication | A selected release policy accepted a specific version/pointer | Rollback of unrelated external mutations |

Use actual per-output dependencies when known. In a multi-asset task that separately transforms customers and orders, do not invent all input-to-output edges. Declared coarse lineage, observed read lineage and explicit source-attributed column lineage can coexist, with their evidence kind visible. Current OpenLineage includes an explicit Lineage Job Facet specifically for precise edges; simple cross-products can be wrong. [O08]

Readiness is a query over a requested target, required coverage, pinned/mutable identity, freshness, required checks, effect uncertainty and optional acceptance policy. It should return a reasoned state such as ready, missing, stale, blocked by check, or unknown, with the evidence cut. A check result for v1 cannot satisfy a required check of v2. A recorded successful task does not prove today’s mutable target is intact. A retained successful result whose artifact was deleted cannot satisfy a value-consuming dependency.

Do not make every downstream run demand independent validation: the user selects the contract. The default can remain successful execution with truthful reported outcomes. Stronger policies should remain clear and optional.

## 5. DAG continuation, selected re-execution and retries

The plan names the necessary modes, but needs operations with observable selection rules. Dagster supports failure-based reexecution and selected steps; Airflow supports clearing failed tasks and selecting upstream/downstream scope. These are established user expectations, so RustFlow needs concrete behavior rather than merely a “resume” slogan. [D07; A01]

### Required operations

| Operation | Proposed observable behavior |
|---|---|
| Continue interrupted run | Reconcile owned/unknown attempts, reuse retained committed successes under the same run context, and admit remaining ready tasks |
| Retry from failure | Create new attempts for retryable failed invocations and continue affected unfinished descendants; retain prior successes and the failure history |
| Rerun selected tasks | Create a child run/reexecution generation from explicit task seeds, including successfully completed seeds when requested |
| Rerun selection and downstream | Compute the descendant closure through task dependency edges; include dynamic mapped identities in scope; preview exact invocations/outputs |
| Rerun selected asset partitions | Resolve dependency mappings and bound producers; expand non-subsettable task groups; retain actual selected and expanded scope |
| New definition run | Explicitly capture a new definition/environment/config revision and evaluate reuse eligibility; never silently substitute new code into exact continuation |

For omitted upstream work, every value/data input must have a retained usable parent result or an explicitly supplied compatible external version. A control-only prerequisite can be satisfied by an appropriate retained successful execution record. Missing artifacts, changed mappings, required checks or unresolved effects block with a named reason. Offer an explicit “include missing prerequisites” expansion; do not silently rerun a large upstream subgraph or take whatever `latest` currently points to.

For an A → B → C graph with independent D, B failing must not require rerunning successful A and D. A child run selecting B plus descendants reruns B and C, points to A’s selected retained input, records its parent run and leaves the previous history intact. If A’s required output is gone, the preview identifies A as an unavailable prerequisite. For a selected dynamic child, identity must include its stable map key, not its array position; collection membership and ordering must be frozen/sealed for exact continuation.

The selected task scope and data-impact scope are related but different. A no-asset cleanup task can be selected and have descendants. A multi-output task may change siblings beyond the originally selected asset. Show both dimensions.

### Retry policy

Persist attempt count, maximum attempts/retries, retryable error classification, backoff, chosen jitter, `next_eligible_at`, per-attempt timeout, run deadline, cancellation state and effect contract. Waking a finite controller must not reset these. Define whether the count includes the initial attempt. A late output from a fenced attempt cannot become the result of a newer one.

Known failure, lost acknowledgement, expired controller lease and cancellation request are different states. Automatic retry follows declared idempotence/destination deduplication or authoritative lookup. Unknown effects require reattachment/reconciliation. A batch over 100 asset partitions is still one invocation; per-partition retry requires an explicit subset-safe or checkpoint contract.

Hooks should be ordinary follow-up task requests driven by committed outcomes. Their failure/history is separate unless the flow deliberately includes them in its success condition. This prevents a notification hook crash from erasing a successful producer while still allowing required postconditions.

## 6. Partition and mapping contract

The four v2 partition categories are adequate, but the named calendar and mapping behaviors must be specified and tested. The `time_window` row in `design-source.json` currently lists daily/hourly/monthly and does not explicitly list weekly. Add weekly to the requirements and acceptance matrix. [P3 partition-semantics]

| Family | Required RustFlow semantics |
|---|---|
| Static | Revisioned explicit key membership and stable identity; set/range selection with defined ordering |
| Dynamic | Transactional add/retire; discovery cursor/completeness; no deletion from absence on one page; historical membership and reintroduction rules |
| Time window | Half-open intervals, timezone/calendar revision, start/end bounds, inclusion/exclusion rules, availability cut and open-window policy |
| Hourly | Repeated civil hours have distinct identities; nonexistent hours have a declared policy; minute offsets are explicit |
| Daily | Calendar days, including 23/25-hour DST cases where applicable; offsets independent of wake time |
| Weekly | Declared week anchor/start day and boundary convention; no assumption that every user wants ISO weeks |
| Monthly | Calendar month boundaries/anchor rules and short-month/leap-year handling; never treat a month as 30 days |
| Multidimensional | Named coordinate dimensions, canonical encoding, sparse valid-coordinate sets, projection/broadcast rules and bounded iteration |

Separate schedule ticks from data intervals. “Run at 02:00” does not define the data’s midnight-to-midnight partition. Persist resolved boundaries so history does not drift when timezone rules or definitions change. Backfills should be able to operate on explicit slices even when a workflow has no recurring schedule. These are RustFlow design requirements; exact Dagster defaults are not being cloned. Dagster exposes distinct calendar partition definitions and time-window mappings; Airflow’s logical date/data interval distinctions are also useful precedents. [D02; A01]

Mapping requirements:

- **Identity:** equivalent coordinate/key under compatible domain definitions; reject or explain incompatibility.
- **Time overlap:** resolve every upstream window intersecting the downstream interval; offsets are defined in named upstream/downstream calendar units. Handle pre-domain/out-of-range prerequisites explicitly.
- **Static relation:** a revisioned many-to-many key relation; missing entries cannot silently create readiness.
- **All:** all eligible upstream partitions at a declared membership/time cut. “All” must not mean a forever-changing infinite future domain.
- **Multidimensional:** dimension matching, projection, broadcast and mixed time/static relations, including absent-dimension behavior. Require explicit broadening where an omitted dimension would otherwise create a large product.
- **Range:** endpoints, ordering, inclusivity and domain revision. A textual key range is not automatically a chronological interval, especially with non-ISO labels or multidimensional coordinates.

Return both existing required upstream slices and required-but-nonexistent slices so the planner can explain gaps. Keep “mapping has no dependencies by policy” distinct from “mapping could not resolve.” Validate partition-level cycles, including offset self-dependencies, instead of rejecting every asset self-edge or accepting a cycle that can never become ready.

Backfills are durable campaigns over requested slices, including static/dynamic/multidimensional selections. Capture producer, mapping/domain revision, reprocessing rule (missing, failed, all, changed), priority, order, maximum active work, batch policy and cancellation. Track requested, admitted, running, succeeded, materialized, checked/accepted, blocked and unknown coverage. A successful task only contributes the materializations it actually reported. Use lazy paging; do not eagerly materialize the full Cartesian product. Airflow’s documented backfill reprocessing and concurrency controls are useful baseline user-facing controls, although RustFlow’s asset campaigns can be more general than time-scheduled DAG backfills. [P2 §7.8; A02]

## 7. Sensors, schedules and declarative automation

Keep the existing transactional evaluation design. An evaluator task reads a cursor plus revision and an evidence cut, proposes bounded discoveries/retirements, requests, observations and the next cursor. A native transaction accepts these together and only committed intents can dispatch. A successful cursor advance says the consumed range and requests are durable, not that requested tasks succeeded. Source event ID, logical request key and execution attempt ID must remain separate. [P2 §7.7]

Support general sensors, materialization/observation sensors, multi-asset condition helpers and run-state/failure sensors through filters plus ordinary evaluator tasks. Define whether a sensor sees every event or a coalesced latest state, how deleted/retired assets behave, how a paused sensor resumes and how out-of-order events are handled. Durable logical keys need a namespace and payload conflict detection. Cursor reset must not silently reset deduplication policy.

For schedules retain cron/calendar expression, timezone, due tick identity, target selection, missed-tick policy (catch up, skip or coalesce), maximum backlog, overlap policy and next wake. A finite external timer supplies opportunities to evaluate due work; it cannot make a dormant process execute. Polling minimum interval is a throttle, not a promised detection latency. Calendar evaluation and task execution are distinct ordinary operations.

Add a small **composable condition model** over candidate asset partitions. Its expression/version, candidate scope, evidence cut, intermediate decisions and result/request must be inspectable. Conditions need `and`, `or`, `not`, dependency quantification, temporal delta and stable labels. Keep unknown evidence explicit; an unavailable source cannot become a false “all clear.” Evaluate at a coherent cut and atomically reserve/deduplicate requested work so concurrent evaluations cannot launch duplicates.

| Attached predicate | Required meaning to specify |
|---|---|
| `missing` | No eligible materialization/observation satisfies the selected target policy; say which evidence qualifies |
| `newly_updated` | A relevant accepted event/version change occurred after the last evaluation cut; define updates versus unchanged observations |
| `any_deps_updated` | At least one mapped prerequisite has a relevant delta; pin whether same-tick proposed work counts |
| `in_progress` | Active/reserved work covers this slice; include queued work and campaigns according to explicit policy |
| `any_deps_missing` | At least one mapped prerequisite lacks qualifying coverage; include explicit required-but-nonexistent slices |
| `any_deps_in_progress` | Any mapped prerequisite has active/reserved work according to the same state policy |
| `eager` | A named reusable expression combining update/missing triggers with dependency readiness and in-flight suppression |
| `on_cron` | A durable due-tick condition plus explicitly defined upstream update/readiness requirements |

Dagster’s current built-ins have consequential defaults, including latest time-partition scope and distinct rules for unchanged observations versus materializations. Copying their names without those rules is not parity. RustFlow can choose clearer defaults, but document them and provide explicit lookback/backfill policies. [D04]

## 8. Checks, resources and authoring conveniences

### Checks and freshness

A check invocation can report many named check results against many exact versions. Record pass/fail, error/unevaluated, severity and policy separately. A required check that emits no result should be missing/unknown under RustFlow’s stronger declared readiness policy, rather than accidentally passing. This is an intentional semantic choice, not a claim of exact Dagster behavior: current Dagster documentation notes particular missing-result and within-step blocking limits. A check inside a task cannot retroactively prevent operations already executed in that same task. [D05]

Freshness needs a declared clock/source: materialization recency, source-data watermark, completeness through a partition, observation age or a deadline. A fresh observer of old data does not make the data fresh. Evaluate at a retained clock cut; show `fresh_until`/deadline and next useful evaluation. Policies express expectations; checking and requesting repair are separate choices.

### Resources and I/O

Provide optional typed resource factories with dependency initialization order, scope (attempt/process), cleanup and failure policy. Resource configuration and secret references are serialized; live clients are instantiated in the worker’s environment. Redact credentials from history and snapshots. A resource dependency graph is setup ordering, not another task scheduler. Supply actual nonsecret resource/environment identity where it matters for reuse.

Offer an optional I/O adapter interface: load a resolved input reference/partition set; persist a value; return a storage/version receipt plus typed metadata. Output handling is part of the attempt and can fail after a user function returns. Do not mark required output semantics complete until the selected write/receipt contract is satisfied. Multiple input slices may load a collection, iterator or explicit mapping; ordering and missing-input behavior must be declared. A store call can be a direct write or staged immutable write, with their different effects visible. Plain commands/functions can keep handling their own I/O. Dagster’s I/O managers demonstrate useful decoupling; reproducing its class hierarchy is unnecessary. [D06]

### Authoring and definition generation

Definitions bundles, merge, asset factories, component YAML, config mappings and resource factories can all compile to the existing native schema. Merge must detect duplicate keys/conflicting producer or partition definitions. Capture generated definition identity and source locations; replay must not execute today’s factory against yesterday’s run. A component does not own a separate queue. Groups, owners and kinds are catalog metadata with indexes and selection predicates.

One task context can expose run/attempt IDs, named input/output bindings, selected keys/windows, configuration, resource handles, logger, cancellation/deadline and checkpoint state; an asset-oriented view can be convenience sugar. Avoid making a global `partition_key` the only context API because v2 explicitly supports heterogeneous per-binding selections.

## 9. Full OpenLineage and optional durable ingestion

### Current code is deliberately narrower

`crates/flow-model/src/observation.rs` identifies an opt-in local, single-event development wire and fixes `SCHEMA_URL` to `urn:rustflow:openlineage:run-event-dev:1`. `observation/event.rs::parse` requires the run-event shape and rejects a different schema URL. It accepts all six named run states and preserves opaque facets in the supported envelope; that is useful existing work, not full upstream-schema compatibility. `JobEvent` and `DatasetEvent` do not fit its required `run`/`job` shape. [L01–L02]

The retrieved OpenLineage documentation is version 1.55.0; the canonical event schema is `2-0-2`. These are separate version numbers. The object model explicitly includes runtime `RunEvent`, design-time `JobEvent`, and `DatasetEvent`, with no run required for design-time events. Events can add inputs/outputs over a run. Facets replace prior instances by the same name for the same entity, rather than recursively merging arbitrary JSON. [O01–O03]

### Four levels of support

Publish a versioned coverage manifest with separate columns for **accepted**, **retained/exportable**, **indexed/interpreted**, and **rendered**. “Full” can honestly mean lossless acceptance and retention of all conforming event/facet data within declared limits, plus generic facet inspection. Rich visualization of every current/future custom facet is an open-ended extension promise and must be stated separately.

| Area | Required coverage |
|---|---|
| Event families | RunEvent, JobEvent, DatasetEvent, with supported schema URLs/versions and a visible unsupported-schema path |
| Run states | START, RUNNING, COMPLETE, ABORT, FAIL, OTHER; preserve metadata updates after terminal state and out-of-order arrivals |
| Core identity | Namespace/name for jobs/datasets, run UUID, producer, event time, schema URL; native correlation kept in a separate envelope |
| Facet positions | Run, job, dataset, input and output facets retained distinctly |
| Run facets | Parent/run hierarchy, nominal time, engine, errors/extraction errors, query handles, execution parameters, environment/tags/test metadata |
| Job facets | Documentation, ownership, type, source code/location, SQL, tags and explicit lineage relationships |
| Dataset facets | Schema, column lineage, quality, datasource, catalog, docs, lifecycle/rename, ownership, subsets, storage, symlinks, hierarchy, tags, type, version and explicit lineage |
| Input/output facets | Read/write subsets and relevant metrics/statistics; preserve input versus output meaning |
| Custom/evolving facets | Opaque schema-labelled JSON without lossy flattening; registered renderers/projectors optional |

The facet family lists above are based on the current primary reference sections. Pin the shipped schema/facet inventory rather than hardcode “all current facets” forever. Column lineage must preserve direct/indirect relationships and transformations where reported. Dataset subset facets can carry richer conditions than one date string. Explicit lineage facets avoid false all-input/all-output edges. [O04–O09]

### Ingestion architecture

Use a common importer with transport adapters. Baseline finite mode can import complete local files, immutable object batches or queue pages. An optional HTTP receiver or broker consumer acknowledges only after durable raw acceptance in storage. The raw archive is independent of orchestration authority; asynchronous projectors can lag without losing payloads. A listener service is optional because producers can deliver durable files/objects for later finite ingestion. OpenLineage’s Python client supports remote filesystems, but its documentation explicitly warns about unreliable cloud append; use immutable objects/atomic local sealing, not a shared append-in-place object. These are input transport options, not the internal archive format. [O10]

**Storage recommendation under the user's latest access-pattern direction:** live small updates, current catalog and recent point inspection belong in SQLite locally or PostgreSQL in the shared deployment. Batched immutable **Parquet** is a strong candidate for archived events, materializations, checks and lineage when queries scan, filter or aggregate across history. Partition by an explicitly chosen event/receipt date with bounded shards, order rows for the measured run/job/asset queries, and batch rows from a durable outbox into sensibly sized files. Avoid one tiny file per event and one partition directory per high-cardinality run/asset. Keep small manifests and native raw artifacts in their useful point-retrieval formats. Preserve full OpenLineage bytes in a raw column when the archive is their canonical retained copy, or use a durable artifact reference when that payload already has a canonical artifact; do not create unnecessary parallel copies merely to support two formats. Existing JSON/JSONL producers remain valid input transports. Publish committed file manifests only after successful durable upload; checkpoint the outbox only after publication, and replay it idempotently after interruption. Iceberg is not part of the proposed internal architecture. Actual scan selectivity, point-read amplification, file size, late-arrival layout and compaction cost should determine the measured format/layout choice; Parquet is not mandated for every record.

For every accepted event retain raw bytes (or an explicitly equivalent lossless representation), checksum, ingestion ID, producer envelope, received time, source object/version/offset, validation status and correlation status. Keep raw payload separated from browser-safe projections. Size/depth/rate limits are valid, but reject/quarantine explicitly; silently truncated “full events” are not full support. Retention/export must report any administrative redaction or deletion.

Deduplication cannot be only `(runId, eventType)`: repeated RUNNING/OTHER and incremental updates are legitimate. Prefer transport message identity plus payload digest; exact repeat replays while same identity/different payload conflicts. Multiple sources that happen to emit equal payloads need a stated duplicate policy. Do not discard distinct events solely because the run is already terminal.

Maintain event time, received time and source order separately. Replay projections deterministically from a recorded source cut. Where sources have no reliable total order, retain ambiguity and show a declared projection precedence rather than claim universal chronology. Facets replace as whole instances for their proper entity scope. Preserve historical versions, dataset rename/lifecycle links and parent-run relations. Never merge datasets by display name alone.

Schema URLs are identifiers, not an instruction to fetch or execute arbitrary remote content. Use bundled/pinned schemas and an optional controlled registry. Unknown optional facets remain viewable/exportable. A projector must not drop their raw content. OpenLineage events remain attributed observations: a COMPLETE event cannot directly complete a RustFlow attempt, authorize a release, or make a quality assertion authoritative. Any optional readiness mapping is a separately declared policy over authenticated/attributed evidence. [P3 DEC15; O02–O03]

## 10. Static frontend

A static frontend is feasible and useful for read-only inspection, but it is a distinct deployment contract from a server-rendered inspection page or an SPA that still requires live API calls. Existing `web/assets/app.js` uses `POST /session`, `/query` and a session capability; copying those three assets to an object store will not provide an operational static viewer. [L04]

Introduce a shared read-model/data-source boundary:

- A **snapshot source** reads a published immutable manifest and indexed/paged data collections plus log/artifact references at one consistent committed cut. Small entity views can use direct point-readable blobs; broad history views can use partitioned Parquet. Choose each representation from its actual browser query pattern.
- An **optional live source** uses the same query schema against a read-only service; authentication and freshness differ, not the core UI components.

The snapshot manifest needs schema version, snapshot/workspace identity, source sequence/cut, generated time, data completeness, checksums, available collections and pagination/index references. Build from one consistent store read. Write all immutable chunks, then publish the manifest pointer last. Show “as of” prominently; absence beyond the snapshot cut is unknown. Keep large raw lineage payloads and logs lazy-loaded. A browser-compatible Parquet reader/query engine may use partition/file statistics and HTTP range reads where the static host supports them; verify that combination with the chosen implementation instead of assuming it is cheapest for one-run detail views. Client-side filtering is sufficient for small views; prebuilt indexes/paged collections handle larger ones without requiring every browser to parse the entire store. The UI's read representation is independent of the live concurrent control database.

Static pages can display run DAGs, failure causes, selected/reused work, partition heatmaps, campaign progress, checks, asset/version history, lineage, sensor evaluations and raw facets. A historical snapshot cannot submit/cancel/retry or accept lineage events by itself. Such actions require a separately configured native command/API or an exportable request to be applied by an authorized engine. This is consistent with v2’s first browser release being read-only. [P3 DEC28]

Serve metadata as untrusted text, sanitize any supported Markdown/HTML, allow only safe URL schemes, and keep credentials and local secret paths out of exported snapshots. These are concrete export/renderer requirements, not a need for a new orchestration service. Hosting access control belongs to the selected static host or optional read service. Dagster’s normal UI is served by a webserver that answers GraphQL; it is not a precedent for zero-backend static operation. [D11]

## 11. Version caveats and semantic parity

The attachment itself says it is conceptual and not version-verified. Current retrieved Dagster pages generally display 1.13.31 (one type page 1.13.30). Treat these as observed documentation versions, not a frozen compatibility target.

- `SourceAsset` is deprecated in favor of `AssetSpec`; observation capability remains useful. `observable_source_asset` is documented as beta. [D01]
- `multi_asset_sensor` is deprecated and its use cases largely move to `AutomationCondition`; retain multi-asset reaction semantics without copying the old API. [D10]
- Freshness naming has changed. The old freshness policy became `LegacyFreshnessPolicy`; newer `FreshnessPolicy` was exported at top level in 1.12. Current freshness checks/sensor helpers can be superseded by policies. Do not write “FreshnessPolicy is deprecated” without the version/context. [D05; D10; D12]
- `ExpectationResult` is an older event-style vocabulary still present in the execution reference. RustFlow can normalize it to generic check/diagnostic evidence without adopting a second validation mechanism. Do not claim it is removed based solely on age. [D07]
- `BackfillPolicy`, multidimensional mapping and some asset/component APIs have lifecycle caveats. RustFlow’s declared behavior and tests are the contract; copying an API name does not convey maturity. [D01–D02]
- Airflow documentation routes can move and `stable` changes. The source register includes the retrieved version context; the selected-run/backfill comparison makes no claim that RustFlow alone supports these operations. [A01–A02]

## 12. Acceptance cases to add to v2

The existing J01–J06 projects are valuable but do not cover the entire attached list. Add these observable scenarios; implementation-specific unit tests can follow them.

| ID | Scenario and required result |
|---|---|
| S01 | A→B→C plus independent D; B fails. Resume retries B/C as needed, preserves A/D successes and exact input lineage |
| S02 | Select previously successful B plus descendants; preview includes B/C, uses retained A input, preserves parent run history |
| S03 | Delete A’s retained artifact before S02; selection blocks with a missing prerequisite or explicitly approved expansion |
| S04 | Multi-asset required A/B emits A then raises; no successful native partial batch, external partial effect remains visible |
| S05 | Same multi-asset allows subset; A is credited, B remains unfilled; selecting A on a non-subsettable producer previews B impact |
| S06 | Repeat outcome-batch ID with same payload versus different payload; replay versus conflict |
| S07 | Update latest input pointer between original attempt and retry; exact continuation does not silently change inputs |
| S08 | Check v1 passes, v2 is produced, required v2 check absent/failed; downstream cannot borrow v1 evidence |
| S09 | UTC hourly→daily, DST day, repeated/missing local hour, week boundary, leap February and short-month anchors map correctly |
| S10 | Dynamic retire/reintroduce during a running campaign; historical selection remains stable and new policy is explicit |
| S11 | Sparse date×region selection with static rename and time-window mapping; no accidental Cartesian expansion |
| S12 | All-upstream mapping during concurrent key discovery; retained membership cut determines requirements |
| S13 | Crash around sensor cursor/catalog/request acceptance and two competing evaluations; no lost accepted request or cursor overwrite |
| S14 | Same logical run key with changed payload conflicts; cursor reset does not accidentally create duplicate external work |
| S15 | Compose missing/update/in-progress predicates over mapped slices; inspect false/unknown reasons and same-tick suppression |
| S16 | Miss scheduled ticks across DST/controller downtime; catch-up/skip/coalesce and deadlines follow declared policy |
| S17 | Resource init fails, I/O write partially succeeds, cleanup fails; attempts record distinct outcomes and retry effects correctly |
| S18 | Dynamic map discovers children in a different order on restart; stable keys prevent duplicate or reassigned child identities |
| S19 | Merge generated definitions with key/producer/mapping conflict; refuse before work starts with useful source locations |
| S20 | Import all three OpenLineage event families, all standard facet fixtures, custom facets, late OTHER, duplicates and conflicting order; retain/export complete data and deterministic projections |
| S21 | A job has two independent input/output paths; explicit lineage preserves two real paths instead of four false combinations |
| S22 | Stop all RustFlow services and host exported UI/data on a static HTTP server; run/asset/partition/check/lineage inspection works at the shown cut |
| S23 | Kill ingestion after durable raw acknowledgement but before projection; replay recovers every acknowledged event without granting task authority |
| S24 | A zero-asset compaction task and ingestion declare the same resource key; common admission applies, with no fabricated materialization or maintenance-specific job type |

## Source register

### Supplied and local sources

- **P1:** `/workspace/scratch/a5c699ad9641/review/plan/redesign-work/report/assessment.md` (v2, 2026-11-26), especially §§7–9.
- **P2:** `/workspace/scratch/a5c699ad9641/review/plan/redesign-work/report/semantic-contract.md` (§7 extract).
- **P3:** `/workspace/scratch/a5c699ad9641/review/plan/redesign-work/report/design-source.json`, decisions, partition semantics and J01–J06.
- **U1:** `/workspace/scratch/a5c699ad9641/inputs/concepts/Pasted text(1).txt`, the 142-entry supplied inventory.
- **L01:** `/workspace/scratch/a5c699ad9641/review/project/crates/flow-model/src/observation.rs`, wire and schema constants.
- **L02:** `/workspace/scratch/a5c699ad9641/review/project/crates/flow-model/src/observation/event.rs`, `parse`, `named`, `facets`, `indexed_view`.
- **L03:** `/workspace/scratch/a5c699ad9641/review/project/docs/runbooks/graph-multi-assets-candidate.md`, shared-terminal boundary and exclusions.
- **L04:** `/workspace/scratch/a5c699ad9641/review/project/web/assets/app.js`, `post`, `/session`, `/query`.

### Primary web sources, retrieved 2026-11-29

The references below record exact URLs and tool retrieval IDs for independent verification. Requirements/proposals in this report are the reviewer's design analysis, not assertions that the external products implement those proposed rules.

| ID | Source URL |
|---|---|
| D01 | https://dagster.io/docs/api/dagster/assets |
| D02 | https://dagster.io/docs/api/dagster/partitions |
| D03 | https://dagster.io/docs/api/dagster/schedules-sensors |
| D04 | https://dagster.io/docs/guides/automate/declarative-automation |
| D05 | https://dagster.io/docs/api/dagster/asset-checks |
| D06 | https://dagster.io/docs/api/dagster/io-managers |
| D07 | https://dagster.io/docs/api/dagster/execution |
| D08 | https://dagster.io/docs/api/dagster/resources |
| D09 | https://dagster.io/docs/api/dagster/metadata |
| D10 | https://github.com/dagster-io/dagster/blob/master/MIGRATION.md |
| D11 | https://dagster.io/docs/guides/operate/webserver |
| D12 | https://dagster.io/docs/guides/observe/asset-freshness-policies |
| D13 | https://dagster.io/docs/api/dagster/dynamic |
| D14 | https://dagster.io/docs/api/dagster/ops |
| D15 | https://dagster.io/docs/api/dagster/config |
| D16 | https://dagster.io/docs/api/dagster/types |
| A01 | https://airflow.apache.org/docs/apache-airflow/stable/dag-run.html |
| A02 | https://airflow.apache.org/docs/apache-airflow/3.3.2/core-concepts/backfill.html |
| O01 | https://openlineage.io/docs/spec/object-model/ |
| O02 | https://openlineage.io/docs/spec/facets/ |
| O03 | https://openlineage.io/spec/2-0-2/OpenLineage.json |
| O04 | https://openlineage.io/docs/spec/facets/run-facets/ |
| O05 | https://openlineage.io/docs/spec/facets/job-facets/ |
| O06 | https://openlineage.io/docs/spec/facets/dataset-facets/ |
| O07 | https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet/ |
| O08 | https://openlineage.io/docs/spec/facets/job-facets/lineage/ |
| O09 | https://openlineage.io/docs/spec/facets/dataset-facets/subset/ |
| O10 | https://openlineage.io/docs/client/python/configuration/ |

No native RustFlow tests were run for this review. Source statements are confined to the inspected files and the supplied assessment; the CSV's plan-coverage labels are not feature-release or test-pass claims.
