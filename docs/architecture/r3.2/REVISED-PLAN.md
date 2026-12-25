# RustFlow architecture review and revised development plan

**29 November 2026 | Proposed revision 3.2 | Review and design, not an implementation change**

## 1. Decision

Continue the selective rearchitecture proposed in revision 2. Its central semantic model is sound: tasks execute work; assets and asset partitions describe the data consumed or produced; materializations, observations and checks give those executions meaning. Ordinary functions, including functions with no asset involvement, must remain useful without publication ceremony.

The plan needs substantial additions before implementation should follow it as a complete target. Shared-backend execution, portable environments, public retry/resume/selection, a static asset catalog and standard OpenLineage interoperability must become concrete delivery requirements. Statements such as “one authority,” “atomic transaction,” “full OpenLineage” and “safe resume” must name their scope and observable behavior.

**Recommended storage architecture:** use local SQLite or PostgreSQL for live coordination, recent operational queries and current catalog indexes; local files or S3 for immutable artifacts; and batched Parquet datasets for history that benefits from columnar scans. Keep small versioned manifests for object discovery and publication. Do not introduce Iceberg into RustFlow's internal persistence without a demonstrated requirement it solves. Iceberg tables remain ordinary user assets that tasks can produce, observe, validate or compact.

This is an access-pattern recommendation, not a claim that one format is always fastest. The user's latest clarification reopens the earlier blanket Parquet choice. Section 4 makes the choices and their limits explicit.

Revision 3.1 applies the extract/load case in WORKFLOW-CASE-STUDY.md and the user's follow-ups: PostgreSQL is required for shared coordination, SQLite supports local testing, S3 is artifact/history storage, and native policies cover evidence-based gates, ordered partitions and manual recovery holds.

Revision 3.2 adds optional task-based worker capabilities, eligibility policies, affinity and stable task-domain assignment. It incorporates the user's correction: workers are configured for tasks, with no asset routing or worker asset-ownership layer. WORKER-PLACEMENT.md specifies compatibility queries, policy changes, safe reassignment and performance limits.

The same application-facing commands and SDK should work across supported deployments. A backend is a configured deployment profile, not an invitation for users to understand internal leases, event tables or export manifests.

## 2. What the supplied materials establish

The separately supplied project and the source embedded in revision 2 contain the same 1,777 regular files, compared byte for byte: no additions, deletions or changes. This review therefore concerns one implementation snapshot and a proposed redesign, not an implemented update. The source findings and exact locations are in SOURCE-EVIDENCE.md and source-evidence.json.

| Area | Confirmed implementation or v2 finding | Required plan change |
|---|---|---|
| Task and asset model | Substantive task, asset, partition, mapping and observation foundations exist. V2 correctly separates execution from data meaning. | Preserve them and specify the missing public behavior. |
| Ownership | An OS lock owns the whole workspace through ordinary execution; another owner receives WORKSPACE_BUSY. | Introduce independent task claims and short backend transactions. A workspace-wide run lock cannot implement the requested cluster behavior. |
| Backend support | The local candidate requires SQLite WAL, Linux x86-64 and the admitted btrfs configuration. No S3 implementation was found in production Rust, Python or web code. | Replace machine-specific admission with documented storage capabilities and supported platforms. |
| Python portability | The candidate requires a particular CPython 3.13.15 binary and library tree; ordinary venvs and same-version alternative builds do not qualify. | Support normal Python distributions, environments, wheels and optional containers. |
| Retries | The current fresh-task policy rejects nonzero retry counts. | Implement ordinary RetryPolicy and durable retry scheduling. |
| Resume | Significant internal recovery exists, but there is no coherent public resume/reconcile/cancel journey. Unfinished work can prevent opening the workspace for other work. | Make recovery scoped, inspectable and usable; preserve uncertainty without routinely blocking unrelated work. |
| Partitions | Per-task overrides and mapped DATA already exist. Sibling ports still share the task's effective coordinate. | Generalize to independent per-input and per-output selections of zero, one or many asset slices. |
| Web | A loopback inspection UI exists, and a self-contained static archive report exists. | Extend static output into a searchable asset/run catalog with transitive lineage. Copying the current UI assets alone is insufficient. |
| OpenLineage | Local observation replay exists, but the parser requires a private RustFlow run-event schema URL. | Accept the standard event families and preserve facets, provenance and raw payloads. |
| Developer experience | Ordinary success already needs no separate publication; the SDK already generates routine intent IDs. | Preserve these conveniences and extend them consistently to the CLI. |

No RustFlow build, product test, fault injection or benchmark was executed in this review. New acceptance scenarios are specifications.

## 3. Product contract

RustFlow should let a developer write ordinary tasks, describe relevant assets and partitions, run them locally or on several interchangeable nodes, inspect retained progress, and resume or selectively re-execute work with clear explanations.

### Required behavior

1. One native execution model serves Python, CLI and declarative authoring.
2. Tasks can produce or consume zero, one or many assets or asset partitions.
3. A node can join a running deployment using the same backend profile and begin compatible ready work without peer discovery, inbound worker ports, a broker or a resident RustFlow leader.
4. Nodes may stop, disappear or restart. Durable state survives independently of them, and stale nodes cannot overwrite accepted native outcomes.
5. A failed run can continue from failure while preserving valid successes. Explicit selections can include downstream or upstream closure.
6. Sensors, schedules, partition mappings, backfills, checks, resources and lineage are first-class semantics.
7. Static hosting supports meaningful inspection while no RustFlow process is running.
8. Standard OpenLineage events can be ingested later from durable storage.
9. Installation uses supported releases and ordinary packaging. Strong reproducibility is optional, not a requirement to run a simple function.
10. Successful execution, materialization, data change and input consumption remain distinguishable; native conditions can use the required evidence.
11. Schemas and lightweight transform provenance are retained with the asset observations/versions they describe.
12. Batches/partitions can require predecessor success, with explicit wait, skip or failure behavior.
13. An asset/partition may forbid automatic repeat execution and retain a durable recovery hold until supported operator resolution.
14. Workers can declare supported tasks and users can configure task eligibility, preferences and optional stable assignment. Placement never resets task ordering, retry or recovery decisions.
15. Configuration and flows can be managed in a project repository and applied to a backend through a reviewed plan.
16. Retention is declared, reference-safe and performed opportunistically by workers.

“No separate networking” means nodes need only outbound access to the configured backend, artifact locations and systems their tasks use. It does not mean different computers can share an ordinary local directory without a storage service. A cluster also needs compatible task code, dependencies, credentials and access to its inputs. Standard immutable source bundles, installed projects or container references supply that requirement; backend discovery cannot manufacture a missing execution environment.

Local mode uses SQLite on one host, including multiple local workers, and requires no PostgreSQL service. Shared deployments use PostgreSQL for persistent ACID state and coordination. Local files or S3 store artifacts, history and static exports. S3-only coordination is outside the target; the earlier candidate protocol and delivery milestone are withdrawn. The same logical execution/recovery contracts apply to the two supported control backends.

### One authority means one set of rules

Keep one authoritative state-transition implementation and enforce it at backend commit boundaries. Multiple processes can execute those rules concurrently. The project must replace wording that equates a single authority with a single long-lived owner process or one lock held for an entire run.

## 4. Storage design from access patterns

### 4.1 Separate three responsibilities

| Responsibility | Typical operations | Recommended representation |
|---|---|---|
| Live coordination and current state | Claim one ready task, renew ownership, advance a cursor, record retry time, cancel, resolve current asset version | Indexed transactional rows in SQLite or PostgreSQL |
| Artifacts and large payloads | Write once, read by identity, stream bytes or ranges | Immutable local files or S3 objects, normally in their original useful format |
| Historical analysis | Filter many events by time, run, task, asset or partition; project selected columns; aggregate across runs | Immutable batched Parquet datasets with manifests and useful partitioning |

Recent operational history can remain in SQL alongside the live state. “Historical” does not automatically mean “analytical”: opening one failed run and reading its final error is a point query. The SQL index or a compact retained run manifest should answer that without scanning the event lake.

Likewise, a current asset catalog and graph traversal require indexed lookups. Keep current asset/partition state and lineage adjacency in the operational database or a rebuildable local read model. Archive their change history in Parquet. Do not make every dependency-readiness decision scan object storage.

### 4.2 Recommended data layout

Use separate logical datasets for task events, run events, materializations, checks, trigger evaluations, imported observations and lineage assertions. Share identity conventions and schema evolution rules. Avoid one enormous mostly-null union table.

For higher-volume history, a starting layout is:

    history/v1/task_events/event_date=2026-11-29/part-<batch-id>.parquet
    history/v1/materializations/event_date=2026-11-29/part-<batch-id>.parquet
    history/v1/checks/event_date=2026-11-29/part-<batch-id>.parquet
    history/v1/lineage_assertions/event_date=2026-11-29/part-<batch-id>.parquet

A deployment or tenant prefix provides isolation before these paths. Introduce a bounded hash shard only when write parallelism, partition size or query measurements justify it. Do not partition directories directly by run ID, task ID, asset key or every asset partition: those values can create a very large number of tiny directories and files.

Partition rules belong to a dataset layout version. Date is a starting granularity, not a universal constant; a small installation may use coarser periods, and very large streams may use finer ones. Run-oriented tables should normally cluster rows by run ID, task identity and event order within a date. Materialization/check tables should favor asset key, logical partition key and time. Lineage tables should favor the identities actually used for neighborhood queries. Keep those fields as typed columns so readers can use column projection and row-group statistics. [S10]

Distinguish occurrence time, producer event time and RustFlow acceptance time. Internal lifecycle events can partition by their recorded UTC date. Imported OpenLineage events can use producer event date when event-time analysis is the main workload, while retaining ingestion time and source identity. Late data must still be discoverable in older partitions; neither event time nor a “last date seen” is a safe ingestion checkpoint.

Choose row-group size, target file size, flush age, shard count and sort order from observed workloads. Tens to hundreds of MiB are useful experiment ranges for analytical files, not release guarantees or a reason to hold an event indefinitely. Low-volume installations will sometimes emit smaller files. A bounded flush policy provides timely visibility; compaction addresses accumulated small files when it becomes useful.

Use normal Parquet encodings and a supported codec selected by measurement. The codec is an implementation parameter. A compressed JSON archive is not a required intermediate layer.

### 4.3 Preserve efficient point reads

Retain a small indexed run summary after moving bulk history to S3: run identity, status, times, definition revision, error summary, parent/resume links, relevant event-batch references and artifact references. This can remain in SQL or a compact immutable run manifest. It prevents a request for one run from becoming a scan of every historical partition.

An object manifest is control metadata, not the bulk event format. Small versioned JSON is reasonable for that purpose because it is simple to retrieve and validate; Parquet would add little benefit to a single pointer record. Large logs remain independently streamable artifacts, with searchable log metadata and references in the history tables. Do not embed model binaries, large log streams or arbitrary files in Parquet merely to use one format everywhere.

Queryable OpenLineage fields should be typed and normalized. Preserve the original accepted event bytes in a binary column or referenced immutable payload when lossless replay is required. A Parquet file containing only opaque JSON blobs would forfeit much of the intended query benefit.

### 4.4 Make export and compaction safe

First commit task state and its event/outbox records in SQL. Then an exporter reserves an exact batch, writes immutable Parquet files, publishes the batch manifest and acknowledges those exact outbox records. A crash before export leaves durable work to export. A crash after publication but before acknowledgement replays the same batch safely.

Sequence allocation is not transaction commit order. A simple “export everything above MAX(event_id)” cursor can skip an earlier allocated ID whose transaction commits later. Use explicit pending rows and durable batch membership, or another proven commit-ordered mechanism. Every event needs a stable identity, and a lost acknowledgement must not cause its logical duplication. [S11]

Publish a manifest or catalog generation atomically; file existence alone does not mean the file belongs to the accepted dataset. Compaction writes new immutable files, atomically replaces the manifest generation and retains old files long enough for pinned readers and outstanding export acknowledgements. Compaction must neither lose events nor expose both old and replacement rows as independent history.

Parquet is a file format, not a transaction manager. RustFlow still owns manifest publication, retention and deduplication for its bounded internal datasets. Keep this mechanism narrow. If it evolves toward multi-engine concurrent row updates, branching tables or rich table lifecycle management, reassess a table format then. Those needs have not been established here.

Removal from SQL follows the same order as export: decide and record the removal, export what an archive is owed, then delete. A tombstone is the small indexed run summary of §4.3.

### 4.5 Iceberg decision

Do not make Iceberg an internal backend in this plan. It has real atomic commits and sophisticated concurrency semantics, but it introduces table metadata and catalog behavior that do not directly solve frequent task claims, lease renewals or recent run lookups. The initial history requirement is append-only export with RustFlow-controlled publication, not independent engines concurrently editing the same tables. [S06, S07]

This is a workload-fit decision. It is not a claim that Iceberg cannot do atomic updates, that all catalogs require self-hosting, or that all implementations lack multi-table transactions. The REST protocol includes an optional transaction endpoint; the actual catalog and engine capabilities would still need qualification. [S08]

### 4.6 Performance validation

Measure the complete access path, including object requests, metadata reads, bytes scanned, CPU, file count and compaction cost. Compare:

- task claim/renew/complete latency and throughput under concurrent workers;
- one-run inspection, recent failures, one-asset history and transitive lineage;
- time-range analytical scans and partition coverage over increasing retained history;
- cold-cache and warm-cache behavior;
- exporter lag, late arrivals and a small-file workload;
- recovery with a missing projection or interrupted compaction;
- shared claiming, task affinity and owned task domains against a single-worker PostgreSQL baseline, plus a separate local SQLite baseline, with equal durability and explicit skew/reassignment costs.

Report p50/p95/p99 where appropriate, workload size, task duration, concurrency, storage configuration and costs. Do not substitute an arbitrary small-machine target or a format's reputation for those measurements.

## 5. Cluster protocol and safety guarantees

### 5.1 PostgreSQL is the shared authority

Use ordinary transactions, unique constraints and row-level conditional updates. A worker claims a ready task in a short transaction, assigns a new attempt and fencing epoch, records dispatch intent, then commits before running user code. It does not hold a database transaction open while the task runs.

Queue selection may use FOR UPDATE SKIP LOCKED with bounded polling and fairness. PostgreSQL explicitly identifies queue-like consumers as a suitable use of SKIP LOCKED; its inconsistent view is not appropriate for arbitrary correctness queries. Readiness and input selection require their own correct snapshot/locking rules. [S01]

Renewal and completion check the invocation, attempt, owner incarnation and current epoch. Task completion, accepted result references, materializations/checks and outgoing durable events commit together. Unique logical request keys make retrying a submission safe and detect a reused key with different content.

A task-level claim allows different nodes to work on independent tasks in the same run. There is no run-wide ownership lock. Ready-work indexes, optional notifications and node heartbeats help discovery; none can authorize a commit.

### 5.2 Local mode uses the same logical transitions

SQLite can serialize short writes while task execution happens outside transactions. Multiple processes on the same host may participate using a supported locking/durability configuration. SQLite WAL is a same-host facility; putting its files on S3, a sync folder or an unqualified network filesystem is not a multi-host backend. [S02]

### 5.3 Exact guarantee

Under a policy permitting automatic retry/recovery, the system may execute an invocation more than once after interruption or takeover. Under the supported backend's durability and conditional-update guarantees, it must accept at most one successful native outcome for an invocation generation and reject stale completions.

An asset/partition can instead forbid automatic repeat execution. Persist once-only admission before possible dispatch, independently of run/attempt IDs, and retain a nonexpiring recovery hold when effects are unresolved. RetryPolicy, lease expiry, resume, rerun, backfill and new runs cannot bypass it. Separate operation-scoped repeat prevention, suitable for recurring merges, from once-per-asset/partition admission. Keep admission history after successful or empty completion. A human can reconcile completion, establish no start, or deliberately authorize another attempt through the CLI/SDK. Releasing exclusion alone does not authorize repeat execution or stop an old process; an explicit repeat after uncertainty is an exception to literal at-most-once execution. See PROTOCOLS.md section 4 and the worked case.

This does not give arbitrary external operations exactly-once behavior. A worker can change a database or call an API and then disappear before recording the receipt. The safe response depends on the destination:

- retry using a stable destination idempotency key when supported;
- reattach or reconcile using the original remote-job handle;
- use destination-enforced fencing or a destination transaction when available;
- otherwise retain the uncertainty and require an explicit retry/repair decision for the affected work.

Ordinary function authors need not prepare low-level proof objects. A RetryPolicy is a user choice to permit retries; stronger effect guarantees can be expressed through a small execution contract or an ordinary integration helper. Managed immutable outputs have a safe publication path by default. The system must not advertise “safe to repeat any side effect” merely because task bookkeeping is fenced.

### 5.4 Academic grounding

| Foundation | How it informs RustFlow | What it does not prove |
|---|---|---|
| Gray and Cheriton, leases | Separate time-limited ownership assumptions from failure and recovery. | A timeout proves a paused worker is dead. |
| Burrows, Chubby | Use generations/sequencers at the resource that accepts writes; delayed old requests remain possible. | A lock protects an external service that ignores its fencing token. |
| Lamport / Raft | Separate safety from progress and keep acknowledged decisions durable. | RustFlow needs its own peer consensus cluster. |
| RIFL | Deduplicating a result requires tying completion records to the operation's effects at the relevant boundary. | A metadata outbox atomically commits an arbitrary external API call. |
| Conditional update / transaction semantics | Linearize a claim or accepted result at a backend operation. | Several independent object writes form a transaction. |

These are established foundations, not a proof of an unimplemented RustFlow protocol. Model the proposed state transitions and test the failure boundaries before advertising the guarantee. RustFlow should delegate storage consensus to its backend, not implement Raft over a new worker network. [S12-S15]

### 5.5 Two coordination profiles, shared semantics

Use SQLite for local development/testing and PostgreSQL for multi-host coordination. Both implement the same native atomic commands and policy outcomes. SQLite tests cover logical behavior; PostgreSQL integration tests also cover its actual concurrency, isolation and durability configuration. No object-store coordination implementation, fallback or qualification milestone is required.

S3 remains a supported immutable artifact/history store. Upload before accepting references in the control database; a failed metadata commit can leave an orphan, not an accepted materialization. The database's ACID boundary does not atomically include S3 or an unrelated warehouse. Preserve destination recovery contracts. [S01-S04]

### 5.6 Optional task-based worker policies

Workers declare which task definitions/revisions and execution capabilities they support. Users can narrow assignment by task identity, group/tag, named queue, pool or logical worker. Defaults cover all compatible tasks; a strict policy can require explicit coverage. CLI/SDK queries explain which workers can execute a task and which tasks a worker can execute, using backend registration rather than a worker RPC network.

Named task groups are first-class selectors: allowing a group includes all its compatible member tasks, so membership changes do not require editing each worker profile. Group expansion preserves individual task execution. Specify nested membership, allow-list union, exclusion precedence and conflicting-route resolution. Version group membership and apply edits through the same claim/update rules as task routing.

Separate hard eligibility, soft affinity and optional exclusive scheduling ownership. The native claim transaction validates current accepted capabilities and task policy. Fallback may choose another eligible worker; it cannot leave the hard allowed set. Missing eligible capacity leaves work queued with an explanation. A MultiAsset function remains one executable task; its outputs do not create worker routing rules. Plain tasks and sensor/schedule/control work also have usable defaults.

Stable assignment can give a worker a named task group/queue or a shard of task instances. Prefer explicit assignments for fixed plans; optionally use versioned rendezvous/HRW mapping to propose elastic placement. Persist the applied owner incarnation and generation in PostgreSQL/SQLite. A desired mapping or local ready cache is not authority. Each task resolves to one scheduling domain, and ordinary task claims still control execution and completion. [S28]

Policy updates govern new admissions. Normally drain admitted work before reassignment; an explicitly permitted handoff with tasks still active preserves their individual valid claims. Domain transfer alone neither rejects an otherwise valid completion nor permits a duplicate attempt. Explicit task revocation follows the existing recovery transition. Worker/pool/route changes preserve predecessor evidence, retry budgets, operation identities and manual holds.

This adds no asset-to-worker policies, worker asset ownership or asset write-scope configuration. Materialization and lineage retain their data semantics. Task placement does not itself establish business ordering or independence; existing dependencies, task concurrency and recovery contracts still apply.

Ownership can reduce competing claims and improve locality, with bounded batching and rebuildable local scheduling. Durable per-task admission and accepted completion remain necessary. Do not promise single-node-equivalent performance or weaken commit durability; measure useful work, backend overhead, queue skew and failover under comparable configurations. H-Store supplies a bounded locality analogy, not a performance proof for RustFlow. [S29-S30]

WORKER-PLACEMENT.md contains the full policy contract, illustrative configuration and eighteen acceptance cases.

A worker's capability also lists the roles it accepts: task execution, automation evaluation and each kind of engine maintenance. Roles route work; they are not isolation.

## 6. Execution and developer experience

### 6.1 One task lifecycle

Retain DAG composition, named tasks, data dependencies, control-only dependencies, branching, task groups, dynamic mapping, trigger rules, retries, timeouts, cancellation and deferral. Familiar task states should distinguish waiting, ready, running, deferred, retry-waiting, succeeded, failed, skipped, upstream-failed, cancelled and unknown effects where relevant.

A task exception means the attempt failed. Ordinary return, including False or None, is success unless the author selected a different completion contract. An explicitly declared Boolean check can interpret literal True/False as pass/fail; an ordinary Boolean result remains data.

Proposed recovery defaults are deliberately explicit: no automatic retries unless configured; known task failures follow RetryPolicy subject to asset/partition admission and recovery policy; an uninstrumented interruption with possible external effects waits for reconciliation. A managed-output-only, read-only, idempotent or lookup-capable execution contract can permit automatic recovery. Such declarations are user contracts, not claims that RustFlow proved arbitrary Python pure. A normal resume continues independent safe work and explains affected holds. An explicit retry of uncertain work records the user's acceptance of possible duplicate effects. This should be one understandable recovery action, not manual construction of native proof records.

Trigger rules must operate on durable task outcomes and distinguish skipped from failed. Specify rules such as all_success, all_done, one_success, none_failed and none_failed_min_one_success. A skipped branch should not accidentally block a join designed to tolerate skipping. Airflow's semantics are a useful reference, not a promise to reproduce every Airflow API spelling. [S16]

TaskGroup and graph/asset composition are authoring boundaries over the same task model. Dynamic mapped children receive stable mapping identities and immutable expansion manifests. A crash while publishing an expansion cannot create untracked children or silently duplicate admitted branches.

### 6.2 RetryPolicy

Expose maximum attempts or retries with unambiguous counting, retryable error classification, delay, exponential backoff, jitter, maximum delay and any overall deadline. Persist the next eligible time and retry budget. Restarting a process must not reset them.

Distinguish a failed attempt retry from deferred continuation. A sensor waiting for a condition or a task polling a remote job need not consume a retry or occupy a worker slot. A durable checkpoint is explicit user or adapter state; it is not a serialized arbitrary Python stack.

### 6.3 Simple public surface

The following command shapes are proposed, not implemented commands:

    flow run pipeline.py
    flow runs list
    flow inspect RUN_ID
    flow explain RUN_ID
    flow resume RUN_ID
    flow rerun RUN_ID --from transform --downstream --dry-run
    flow materialize --assets sales --partitions 2026-11-01:2026-11-07
    flow backfill --assets sales --partitions 2026-01-01:2026-01-31
    flow worker --backend team --idle-timeout 60s
    flow worker --backend team --profile loaders
    flow workers inspect WORKER_ID
    flow tasks explain pipeline.load
    flow tick --backend team
    flow recovery list
    flow recovery inspect HOLD_ID
    flow recovery resolve HOLD_ID --action accept-completion
    flow recovery resolve HOLD_ID --action authorize-retry
    flow lineage ingest --source s3://bucket/events/
    flow ui export --output site/
    rflow project plan --target prod --out plan.json
    rflow project apply plan.json
    rflow maintenance status
    rflow retention explain RUN_ID

Routine identities, profiles and low-level receipts are automatic. Commands have readable summaries and a stable JSON output option for scripts. A backend profile can contain both the coordination connection and artifact URI, so workers use the same named configuration rather than repeat internal settings.

The SDK should offer ordinary DAG/task authoring plus convenient asset, multi-asset, sensor, schedule, resource, I/O and check declarations. These compile to the same definitions and transitions. YAML components and definition factories generate those same objects and do not introduce a second interpreter.

### 6.4 Evidence-based conditions

Keep execution completion, requested data coverage, data-version change and confirmed input consumption separate. A native policy can use successful task execution, accepted asset/partition materialization, schema/data-version change, checks, or eligible unconsumed inputs. Reuse these predicates for downstream gating and historical satisfaction, with explicit subject, requested scope, any/all semantics and observation cut. Policy evaluation records the evidence and reason; it is not another execution engine.

A successful optional-output task may emit no materialization. It still satisfies a matching task-success predicate and does not satisfy a required-materialization predicate. Authors can separately require outputs as part of completion. A task-success gate cannot fabricate a missing required data input. A known completed-empty producer can make a materialization condition false; running, incomplete or unknown work remains pending/blocked rather than being inferred empty.

For incremental loads distinguish this poll produced data from accepted unconsumed data exists. The latter includes backlog from earlier polls. Empty current work must not erase older pending inputs. Ordinary explain/dry-run and catalog views expose these distinctions.

### 6.5 Ordered batches and partitions

Provide a native ordered-execution policy over a defined stream/group, ordered dimension and required predecessor. Daily order follows the versioned calendar definition; multidimensional assets can order days independently per customer/region. The predecessor condition can require task success, qualifying materialization or another configured evidence predicate. Apply the same condition to eligible retained history.

When required predecessor work is still pending, running or held, successors wait. Once the required condition is definitively unsatisfied, configure wait-for-repair, skip, or fail-before-execution. Record an upstream/policy failure reason and that user code did not execute. A later resume/replan can reevaluate the condition against repaired history without deleting the prior skip/failure.

Define the chain's starting boundary and how predecessors outside the selected range are satisfied. Choosing a later day must not silently bypass a failed required earlier day. Distinguish previous calendar partition from previous accepted batch in a sparse stream. An empty successful day may satisfy a task-success policy but not a materialization policy. Ordering and concurrency limits are separate: one worker can still process dates in the wrong order. Validate ordered admission and its evidence in the native transaction across nodes/runs; scope it so unrelated streams remain parallel.

Define the ordered acceptance unit. Strict per-day/per-batch prior success normally means separate invocations or explicit accepted checkpoints. A grouped load cannot count its unexecuted members as already successful predecessors. Explicit group-level ordering may check the external predecessor and declare internal application behavior; explain that different contract in planning.

## 7. Resume and arbitrary selection

### 7.1 Public operations

| Operation | Contract |
|---|---|
| Resume from failure | Continue the logical run using compatible retained successes and retry/reconcile the failed or interrupted frontier. |
| Rerun selected tasks | Create a linked execution revision for exactly the chosen task set. |
| From selected with downstream | Include the selected nodes and their transitive downstream closure. |
| Include upstream | Add missing or explicitly requested producers needed by the selection. |
| Asset selection | Resolve declared producers and partition mappings before constructing task invocations. |
| Backfill | Persist a bounded asset/partition campaign, batching policy and progress across runs. |
| Reattach | Find and monitor an already submitted remote operation. |
| Checkpoint continuation | Re-enter compatible user code with its explicitly committed checkpoint. |
| Reuse in a new run | Make a separate positive decision that prior outputs satisfy this new request. |

Do not erase historical task states to implement reruns. Internally, resume can create a new execution revision linked to the original logical run and pin prior successful results. Automatic retries create new attempts. This preserves a clear audit trail and prevents a previously consumed success from being mutated underneath another task.

Dagster's re-execution model provides a useful product reference: selection and from-failure execution require access to retained upstream outputs. RustFlow needs the same practical requirement, especially when a replacement node runs on a different host. [S17]

### 7.2 Resolve prerequisites explicitly

Selecting a downstream task is easy only if its inputs are available. For each input, the plan must either:

- bind an exact retained result or materialization;
- include its required producer under the chosen selection policy;
- accept an explicitly supplied external input;
- or explain the missing prerequisite before starting.

A dry-run displays tasks that will execute, retained inputs that will be reused, downstream closure, partition mappings, blocked checks and uncertain external effects. It must not silently take whatever “latest” happens to exist later.

Definition changes are not universally forbidden. After a code fix, recompile the changed selection into a new revision and retain unchanged upstream results where input/output contracts remain compatible. A changed producer, partition definition, I/O interpretation or missing artifact requires revalidation or recomputation. Keep the ability to make an explicit override with recorded provenance rather than turning every code edit into an opaque refusal.

### 7.3 Failure behavior

For A -> B -> C, where A succeeded and B failed, the ordinary resume plan keeps A's usable result, retries or repairs B and then schedules C. Independent successful branches remain successful. A failed blocking check, unavailable upstream output or unresolved external mutation changes that plan and must be visible.

An interruption during B is not always equivalent to a known task exception. If B already submitted a remote job, resume should look it up. If B changed an unversioned external target and left no reliable receipt, RustFlow should not infer that nothing happened.

Task timeouts, absolute job deadlines and worker idle/drain budgets remain different. A restart cannot silently renew an absolute deadline. Enforcing a hard remote stop requires the remote executor to support it; an absent controller cannot perform cancellation.

### 7.4 Historical satisfaction and consumption

A historical decision names the exact compatible execution or materialization satisfying the current request, plus its policy/scope. An empty successful poll may satisfy that same poll request under an execution policy; it cannot satisfy a new source interval or a materialization requirement. An eligible retained materialization may satisfy data readiness without a fresh producer execution. Explicit rerun instructions remain subject to durable recovery/admission holds.

For incremental consumers, retain exact accepted input-version membership, consumer/target incarnation and processing revision/policy. Retry uses the same logical destination operation ID; intentional reprocessing is explicit. Confirmed consumption may advance without a changed target or a new target materialization. A maximum timestamp, partition key alone or a task-success flag cannot substitute for this evidence.

Protected consumer/input admission remains bound across regrouping: an admitted B1 cannot be retried by silently creating a new operation over B1 plus B2. Resolve the original admission or explicitly authorize reprocessing. Run IDs, batch sizing and incidental code packaging must not bypass a no-repeat policy.

## 8. Asset and data-platform semantics

### 8.1 Assets remain central

Keep stable AssetKey and AssetSpec-like definitions, dependencies, external assets, materialization and observation events, code/data versions, owners, groups, kinds, tags, descriptions, schema and typed metadata.

An asset declaration describes the data and its producer mapping. A task invocation performs work. An asset partition identifies a logical slice, not another executable entity. A task may read an unpartitioned exchange-rate asset and many hourly input partitions, then produce several daily output partitions. A plain compaction task can succeed without producing any materialization.

Materialization identity, logical data version, physical storage version and accepted visibility are different concepts. Repacking an Iceberg table may change a snapshot or files without changing logical content. RustFlow should record the evidence the user or adapter provides instead of inferring a new data meaning from the task's name.

By default, native producers serialize overlapping declared output scopes within the deployment: the same asset partition conflicts, and a whole-asset write conflicts with its slices. The planner derives this scope from output declarations and presents unknown overlap conservatively. This is native admission, not exclusion of external clients. Uncertain mutable external work retains the relevant conflict hold until reconciliation; fenced managed outputs can permit takeover. Concurrent production of independent immutable versions may be enabled explicitly, with a defined current-version selection or expected-parent promotion policy. “Last process to report” must not silently determine which version is current. Imported observations retain their own provenance and do not acquire the native producer's authority.

Publication checks the resource-scoped generation as well as the task epoch in the same authoritative transaction; an epoch local to one task cannot order different producers of the same asset. A materialization whose scope was first reported at completion can be retained as history and shown as last observed, but it cannot retrospectively claim exclusion during execution. Managed current-pointer promotion still needs conflict validation. Dynamic producers needing exclusion declare/reserve the discovered scope before mutating it through the common task API.

### 8.2 MultiAsset and graph-backed assets

A multi-asset function is one task with multiple declared outputs. Its normal completion commits one accepted native bundle containing the materializations it actually produced. Default completeness must be explicit: an asset-specific declaration can require all selected outputs; an ordinary task that reports optional materializations does not automatically promise them all.

Support subset execution only where declared safe. If a function cannot independently compute a chosen subset, expand the execution set to the whole group and show that expansion. Retrying one missing asset is not automatically safe when the original invocation produced five.

Buffered semantic yields become accepted only at the declared completion boundary. A generator that emits an asset record and later throws must not silently establish successful materialization. Explicit partial/checkpoint publication is possible only with its own idempotence and retry contract.

Atomic recording of a result bundle is not an atomic transaction across several external tables. If simultaneous external visibility matters, use a destination transaction or a common publication pointer supported by the destination.

### 8.3 Partitions

Provide explicit equivalents for:

- StaticPartitionsDefinition and DynamicPartitionsDefinition;
- TimeWindowPartitionsDefinition;
- Hourly, Daily, Weekly and MonthlyPartitionsDefinition;
- MultiPartitionsDefinition;
- partition key sets, ranges and sparse multidimensional selections;
- Identity, All, Static and TimeWindowPartitionMapping, with clearly defined multidimensional mappings;
- BackfillPolicy and producer selection.

Version definitions, dynamic membership and mapping rules used by historical runs. Time windows need timezone, start/end conventions, offsets, exclusions, daylight-saving behavior and calendar interpretation. A local civil day need not contain 24 hours; duplicate local clock labels require unambiguous identities. [S18]

Partitioning does not prescribe physical storage. A logical daily slice may be rows in one table, several objects or a request window. A scan page that omits a key does not prove that the key was deleted. Dynamic deletion retires future membership while preserving historical materializations and pinned active campaign meaning.

A sparse landing stream can produce partitions only for nonempty polls and feed an unpartitioned target. Retain successful empty source coverage separately from omitted optional output, unattempted work, failure and unknown coverage. Select exact accepted unconsumed batch versions at a recorded cut, not every theoretical time window or only keys after the largest timestamp. Pin each input's schema/reference and declared application order; late/corrected batches remain discoverable. Protect batches still referenced by consumers. See the ordered policy in section 6.5 and the worked case.

### 8.4 Sensors and schedules

Support generic sensors, asset/event sensors, run-status/failure sensors, durable cursors, RunRequest, SkipReason, structured SensorResult and dynamic partition changes. Convenience sensors are definitions evaluated through the normal task engine.

A successful evaluation atomically accepts its expected cursor revision, evaluation result and durable run-request intents. PostgreSQL/SQLite can perform the relevant catalog changes in the same transaction.

Deduplication keys have explicit trigger/namespace scope. The same key with the same request replays; the same key with changed material content is a conflict. The cursor records accepted evaluation progress, not completion of the requested runs. Two workers evaluating the same revision cannot both advance it.

Schedules retain timezone, logical occurrence, catch-up policy, missed-window policy, overlap policy and the intended definition revision. Deterministic logical occurrence keys prevent two nodes from creating duplicate scheduled requests. If all nodes are off, an external timer must wake RustFlow; an optional resident loop may provide that wakeup without changing persistence semantics. [S19]

Trigger evaluation progress, extraction progress and target consumption have separate identities and commit conditions. Compare and advance an extraction checkpoint together with the accepted task result and exact batch references or explicit completed-empty result. Source reads and file writes happen before that short transaction. A loader confirms only inputs actually applied or authoritatively deduplicated by its destination. The source cursor is defined by the adapter/query contract; poll time alone does not prove that all earlier changes were captured.

### 8.5 Declarative automation and quality

Provide composable predicates for missing data, updated data/dependencies, in-progress work, missing dependencies and cron/freshness conditions. Persist evaluation context and explanations. Define snapshot/event-watermark semantics so repeated polling does not repeatedly request the same work.

Checks bind a named verdict to an exact examined asset or partition version. Keep severity, blocking behavior, freshness and execution success separate. A nonblocking failed check can coexist with a successful task. A check on version 1 cannot validate version 2. Inline assertions and tool-native tests remain valid ways for users to define correctness.

### 8.6 Resources, I/O, configuration and integrations

Resources provide configuration and capabilities with documented construction, dependency and cleanup lifetimes. Concurrency pools are a different concern; a database connection object does not acquire a distributed lock.

I/O managers or equivalent input/output handlers load pinned references, persist returned values and report durable references. Their side effects follow the same recovery rules as task code. Keep native result validation inside the authoritative boundary, but run arbitrary user loaders, codecs and adapters outside database transactions.

Support typed config, environment/secret references, control-only dependencies, optional type checks, output metadata, hooks, definitions merging and ordinary definition factories. Configuration must not copy secrets into durable provenance.

dbt, dlt, SQLMesh, Spark, warehouse clients and other integrations should normally use ordinary tasks and maintained user packages. Let each tool own its internal execution model. Preserve dlt recovery state; isolate dbt invocation artifacts; distinguish SQLMesh recurring execution from applying changed definitions. Do not require a native adapter for every tool.

The attached CONCEPT-COVERAGE.csv maps the entire supplied concept inventory to RustFlow behavior, gaps and acceptance scenarios. Coverage means explicit semantic disposition, not a promise to clone every historical Dagster class or ship every integration in the first milestone.

### 8.7 Schema history and compatibility

Retain observed/reported schema descriptions or references with stable schema identities and provenance. Attach them to the actual source observations, input versions and output materializations they describe. Source, landing and target schemas evolve independently; the current catalog schema is a projection, not a replacement for historical evidence. Schema identity, data version, physical storage version, materialization identity and task identity remain distinct.

An empty poll can record a changed source schema without producing a landing materialization. Mixed historical batches retain their own schema/reader contracts. The user/adapter can allow compatible changes, normalize, quarantine or fail; metadata capture alone does not authorize destination DDL. Retain unknown/partial evidence honestly, and handle schema changes during reads/writes according to the actual adapter contract. Reuse identical schema records by identity rather than copying full structures on every event. OpenLineage schema facets are an interchange representation, not the native history/compatibility implementation. [S22]

RustFlow may record the schema carried by a value it serializes itself. It does not infer a schema from task code and does not read row values to produce metadata.

## 9. Asset catalog and lineage

Keep three distinguishable graph layers:

1. Declared lineage: the definitions say asset B depends on asset A.
2. Execution provenance: this task invocation was supplied these exact input references and accepted these outputs.
3. Observed/attested lineage: instrumentation, user declarations or external events report what was actually read or written.

Supplied references do not prove arbitrary user code read them. Mark actual-read evidence as observed, attested or unknown. Preserve source, confidence and time. Derived graph edges must not silently become scheduler authority.

The catalog should support asset search, partition coverage, latest and historical materializations, checks, owners/tags, source code identity, upstream/downstream traversal and impact views. Multi-hop graph traversal and partition mappings are essential to the requested Dagster-like catalog.

Use namespaced identity and explicit aliases when mapping OpenLineage datasets into RustFlow AssetKeys. A display-name collision must not merge unrelated databases or tables. Preserve distinct declared and observed edges where they disagree.

An asset may reference an Open Data Contract Standard document; RustFlow records its identity and shows its description, ownership, schema and service-level text in the catalog and lineage. RustFlow does not enforce it.

A contract is an agreement its authors state in advance, so RustFlow does not generate one. Where an asset references a contract, RustFlow compares it with its own records: the schema it recorded, the timing it observed and the verdicts of checks named for contract rules. The catalog reports each stated element as consistent, conflicting or unverified. The report stays outside the contract, is not enforcement and does not change a run's outcome. RustFlow's own observations are published as catalog records and OpenLineage facets.

For an incremental merge, preserve exact selected landing versions and prior-target context. A target read and written by the operation is the same asset at different states; record temporal provenance rather than creating a cyclic task dependency. Do not imply that the latest delta rebuilt all target contents. Schema references, SQL/dialect or a transform reference, direct value lineage and indirect match/filter influences can reuse the existing versioned metadata model. Small structured merge details are optional, producer-supplied metadata. The worked case specifies the inexpensive path and its limits.

## 10. OpenLineage interoperability from storage

Storage ingestion is the default integration pattern. RustFlow does not need a permanently running HTTP receiver.

Define a supported OpenLineage version range and accept its standard RunEvent, JobEvent and DatasetEvent families. RunEvent lifecycle updates, design-time job metadata and dataset metadata are different facts. Preserve standard and custom facets, including schema, dataset versions, parent runs, column lineage, quality results, lifecycle changes and unknown extensions. The official object model and facet replacement rules must guide normalization. [S20, S21]

“Full support” should have a published compatibility matrix with three levels: accepted/preserved, normalized/queryable and used by an explicitly configured RustFlow policy. Lossless preservation alone does not mean every facet has a native semantic interpretation.

Support current explicit Lineage Job/Dataset facets where the declared compatibility range includes them. Respect their specified precedence over overlapping legacy column lineage; do not add a false all-inputs-to-all-outputs graph. SQL facets retain statement/dialect information, schema facets describe fields, and subset facets describe selected locations/partitions/predicates. Producer support determines what is actually populated. [S22-S25]

Standard column lineage distinguishes value derivation from indirect JOIN/FILTER influences. It does not provide a complete structured, ordered MERGE branch model or row-level proof. Retain the SQL and available standard facets; optionally accept a small namespaced transform facet for full match predicate, known key pairs, branch order/guards/actions and assignments, with declared/parsed/observed provenance. No new mandatory SQL parser or provenance service is required. The facet metadata schema URL is not an asset schema version. [S22-S27]

### Ingestion contract

- Accept standard JSON events and JSON Lines transports from local storage or S3. Their source format is independent of the chosen internal archive format.
- Prefer immutable producer files/segments or object versions. Track source identity, object version/generation, record offset and content integrity as applicable.
- Support partial-file tails, rotation/replacement, overlapping scans, duplicate deliveries, out-of-order arrival, late terminal events and malformed records.
- Commit observations and ingestion progress together, or use a durable accepted batch with replay-safe projection.
- Keep source-event identity separate from run ID. Several events legitimately share one OpenLineage run ID.
- Deduplicate repeated reads of the same source record by its transport identity. Across copied files or different transports, prefer a stable producer event ID when supplied. Without one, identical payloads are duplicate candidates, not proof of the same emission: preserve source occurrences and make normalization idempotent. Do not collapse two legitimate repeated observations merely because run ID or payload matches.
- Preserve raw payloads and unknown facets; do not fetch arbitrary schema URLs during replay.
- Retain conflicting lifecycle assertions and their provenance rather than letting a late START erase a known COMPLETE.
- Normalize useful fields into typed operational and Parquet schemas. Keep facet updates and historical versions interpretable.

Imported events enrich lineage and observations. They do not independently mark a native RustFlow attempt successful, grant execution permission or publish an asset. A user may deliberately trust a producer's event to satisfy a readiness policy, with that origin recorded. This preserves optional integration without creating a second authority.

Outbound OpenLineage can also be emitted through a durable outbox to files or object storage. It is optional; the importer and core engine should not require a receiver.

Outbound lineage includes job and dataset events for the declared graph as well as run events. Every outbound claim is one of declared, supplied, accepted or observed, and says which. RustFlow emits no column-level value lineage for a native task; declared match, filter, order and group uses are emitted as declared influences.

## 11. Static web hosting

Provide one inspection frontend with explicit data-source adapters:

- a complete exported snapshot that works while RustFlow is stopped;
- an immutable snapshot manifest and static data shards hosted on ordinary HTTP/object hosting;
- an optional authenticated live read API.

A static host must not require POST /session against a local RustFlow server. The existing static archive report is a useful starting point, but the delivered catalog must include run discovery, assets, partitions, checks, attempt timelines and transitive lineage.

An export has a schema version, generation time, data cut/watermarks, immutable file references and pagination/search indexes. Publish the root only after its files are available. The UI pins one manifest generation during a view; it should not combine arbitrary “latest” files from different exports.

Capture the catalog/run state and exact accepted archive-manifest references from one PostgreSQL/SQLite database snapshot. Export pins protect those references until publication and the documented reader-retention period. Record event/batch coverage so the snapshot neither omits the boundary between recent SQL history and archived history nor shows it twice. Compaction preserves old manifest references until their pins expire. Expose successful empty coverage, schema history, consumed/pending batches, ordered-predecessor decisions and recovery holds in the same catalog; a static export remains read-only.

The browser can consume a compact presentation snapshot or query bounded Parquet data through a standard bundled reader when that improves the workload. Do not force a full historical lake download, a special browser server or mandatory cross-origin isolation just to browse a small catalog. The viewer's transfer representation is a presentation concern; it does not replace the authoritative history format.

Read-only static hosting is the baseline. A static page cannot write directly to PostgreSQL or securely carry long-lived administrative credentials. If browser mutations are later supported, use a separately authenticated command API or narrowly scoped command transport through the same native command boundary.

Include freshness labels, offline/stale state, safe rendering of metadata, deep links, accessible navigation and clear limits on available logs or lineage. Publish only the intended metadata; export does not imply public access.

## 12. Portability and ordinary installation

Support standard RustFlow binaries and standard Python packaging on declared operating systems and architectures. Running help, inspection and static exports should not require an admitted custom Python build.

Ordinary tasks use an existing venv, a normal interpreter or an optional container. Dependency preparation may use common packaging tools and maintained wheels. No custom SQLite, Python or DuckDB build should be required for the default product. Optional environment locks or immutable images strengthen reproducibility without controlling whether a basic task can run.

Persist available environment identity for diagnosis and compatible reuse. Do not equate a path change, host change or benign environment difference with automatic invalidity. Conversely, do not reuse an output when its necessary input or serialization contract changed.

Use backend-neutral artifact references in shared deployments. A path to yesterday's worker-local temporary file is not a durable cross-host result. Checkpoints, source bundles and necessary tool recovery state must be reachable by the replacement executor.

Describe actual process-tree and resource enforcement per platform. Standard OS facilities are appropriate where available; a Linux-only hard resource guarantee should not prevent ordinary execution on a supported platform that offers different controls.

## 13. Revised migration sequence

The architecture is proposed; this review does not activate old held features or modify project governance. Once adopted, one short scope document must supersede conflicting old requirements. Do not keep a new friendly README above old mandatory constraints that still forbid the behavior.

| Milestone | Concrete deliverable | Completion evidence |
|---|---|---|
| M0: Replace scope | Adopt the product contract; separate logical authority from singleton ownership; classify obsolete environment, filesystem, release and compatibility restrictions. | One unambiguous current scope and a short disposition map. |
| M1: Define state/backend commands | Common invocation/attempt/result/trigger identities and atomic-command contracts; SQLite and PostgreSQL implementations; immutable artifact references; task capability/eligibility registration, versioned task-group expansion and claim validation. | Two workers claim independent compatible tasks; ineligible claims and stale completion are rejected. |
| M2: Deliver the ordinary vertical slice | Normal package installation, tasks and assets, usable run/list/inspect commands, automatic IDs, persisted outputs, RetryPolicy, worker/task compatibility inspection and group-based worker profiles. | A new user runs a small mixed DAG without candidate profiles or custom interpreter trees. |
| M3: Resume and selection | Public resume, reconcile, cancel, selected rerun, evidence-based historical satisfaction and durable manual recovery/admission holds. | Crash/failure scenarios recover or remain correctly held on another compatible worker; explicit resolution cannot silently authorize repetition. |
| M4: Data-platform semantics | Per-port bindings, sparse/ordered partitions, schema history, evidence-based gates, multi-assets, resources, checks, sensors/schedules and durable backfills. | Mixed-partition, automation and incremental extract/load projects below pass. |
| M5: Catalog and storage integration | Current lineage indexes, standard OpenLineage replay, workload-shaped Parquet export and static catalog snapshots. | Late/duplicate event replay and interrupted export retain correct history; static UI works with the engine stopped. |
| M6: Optimize and qualify task placement | Optional stable task-domain ownership, drain/reassignment and bounded batching; scoped load/failure measurements, portability qualification and removal of superseded paths. | Shared and owned policies pass task admission/recovery cases; published comparative workloads and support limits retain identical durability. |

These are dependency milestones, not a demand for a serial rewrite. Documentation and SDK design, static data-source work, source migration planning and backend conformance fixtures can proceed in parallel when their contracts are stable.

Preserve current valuable tests and safety oracles. Replace requirements before deleting their mechanisms, but do not require a bespoke proof artifact for every ordinary edit. Critical storage/ownership changes need fault and race tests; a copy edit does not need a performance campaign.

## 14. Acceptance projects

### A. Installation and familiar task behavior

Install normally on a clean supported machine. Run tasks returning an integer, False and None; a branching DAG with a tolerant join; a retrying task; a control-only dependency; a no-asset compaction task; and a declared asset task. No separately supplied business check or publication command is required for ordinary success.

### B. Joining a running cluster

Start one worker on a run with independent branches. Add another node using the same backend profile. Both execute useful work in that same run without a peer connection or run-wide lock. Kill one worker, resume its eligible work elsewhere, then allow the old worker to return late and verify that its native completion is rejected.

### C. Failure and selective re-execution

Run a branching DAG with one failed interior task. Resume without rerunning valid successes. Re-execute from an arbitrary node with all downstream tasks, with selected tasks only, and with required upstream completion. Include missing output artifacts and a code fix with compatible and incompatible input contracts.

### D. Mixed assets and partitions

Read many hourly partitions plus an unpartitioned input; produce several daily partitions and a second asset in one task. Include a daily window across a daylight-saving transition, weekly/monthly definitions, dynamic membership and sparse multidimensional selections. Verify requested coverage is distinct from actual materialization coverage.

### E. Automation and backfill

Two nodes evaluate the same sensor revision and schedule occurrence. Crash before and after acceptance and before run dispatch. No accepted logical request is lost; duplicate keys do not create duplicate logical runs. Resume a large bounded backfill without regenerating its entire expansion or deleting historical membership.

### F. External effects

Lose a remote-submit acknowledgement. Reattach by stable token where supported; retain uncertainty where lookup is impossible. Verify that an expired native lease does not falsely claim the previous external worker has stopped. Unrelated work with independent resources continues.

### G. Standard OpenLineage

Ingest all three event families from local storage and S3, including duplicate, delayed and out-of-order events; standard and unknown facets; partial input tails; invalid records; and multiple producers with similar names. Preserve raw payloads and provenance without turning imported COMPLETE into native task authority.

### H. History and static catalog

Export queryable history, interrupt batch publication and compaction, resume without event loss or duplicate logical rows, and query one old run without a whole-lake scan. Host the catalog on a plain static server with RustFlow stopped. Search runs/assets, inspect partitions and traverse several lineage hops from one coherent export.

### I. Restore and format evolution

Restore into an inactive namespace, verify retained references and history, then activate deliberately under a new incarnation. Do not reuse old fencing identities while old workers might survive. Exercise the documented format migration horizon and retention rules.

Use these journeys to judge the product. The full concept matrix and protocol cases supplement them; they should not become a new labyrinth of independent bureaucratic obligations.

### J. Incremental extract/load, schema changes and native policies

Run the worked case: empty successful polls, optional landing files, mixed historical schemas, sparse batches merged into an unpartitioned target, exact input consumption, no-op merges, and loss of destination acknowledgement. Test task-success versus materialization conditions for current and historical work. Require daily predecessor success and verify configured wait/skip/fail behavior across runs, including a repaired predecessor. Kill a task protected by once-only/manual recovery policy: its hold and admission record survive lease expiry, new runs and backfills until explicit supported resolution. Inspect schema/transform lineage in the static catalog. WORKFLOW-CASE-STUDY.md contains the detailed cases.

### K. Configurable task execution by workers

Run extract and load on workers with distinct task-group profiles, then on one local worker supporting both. Add a task to a group without editing worker profiles; inspect nested/overlapping groups and membership updates. Query compatibility in both directions; verify hard routes, soft fallback, ordinary no-asset tasks and indivisible MultiAsset execution. Update capabilities during claims, drain/reassign a stable task domain, restart a logical worker and let stale owners return. Preserve existing task completions, ordered predecessors and manual holds. Compare shared and owned execution under equal durability, including hot routes and idle eligible capacity. WORKER-PLACEMENT.md defines WP01-WP18.

## 15. Required changes to revision 2

- Replace section 8.1's optional shared-authority stance: shared-backend scaling is now a core target, delivered first with PostgreSQL.
- Refine “one fenced writer” everywhere to mean common transition rules with appropriately scoped concurrent claims.
- Replace generic transactional-store language with explicit SQLite local and PostgreSQL shared atomic commands; use S3 for artifacts/history, with no S3 coordination delivery branch.
- Replace section 12 / DEC28's loopback-only browser assumption with static catalog export as a required path, preserving read-only defaults.
- Add concrete RetryPolicy, public resume/selection, scoped execution/materialization satisfaction, ordered work, manual recovery holds and portable-environment contracts.
- Extend partition and multi-asset details, including weekly definitions, per-port cardinality, subset behavior and partial failure.
- Add explicit I/O/resource/configuration and automation-condition behavior.
- Replace the private observation schema with versioned standard OpenLineage interoperability while retaining conservative authority rules.
- Specify current catalog indexes separately from immutable historical data, selecting formats by workload.
- Reject Iceberg as an internal dependency at this stage; preserve ordinary task support for Iceberg assets.
- Add optional task-based worker capability/placement policies, explainable compatibility and safe stable assignment without an asset ownership layer.
- Keep the user-facing model simple and retire old restrictions explicitly rather than allowing them to remain hidden implementation gates.

## References and supporting material

SOURCES.md contains primary research and official documentation, with the claim each supports. SOURCE-EVIDENCE.md contains source paths and line locations. PROTOCOLS.md develops the backend commit boundaries and failure cases. WORKER-PLACEMENT.md specifies task policies and their performance boundaries. CONCEPT-COVERAGE.csv maps the supplied Dagster inventory. None of those files claims that the proposed implementation already passes.
