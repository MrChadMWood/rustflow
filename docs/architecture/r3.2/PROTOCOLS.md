# RustFlow protocol contracts and failure boundaries

**Proposed revision 3.2 supplement, 29 November 2026. These protocols have not been implemented or model-checked in this review.**

Shared coordination uses PostgreSQL; local execution/testing uses SQLite. S3 stores artifacts/history and is not a coordination backend. The earlier S3-only candidate is historical research, not a current requirement.

## 1. Common identities and invariants

Persist deployment namespace/incarnation, logical run ID, immutable execution revision, task invocation ID, attempt ID, worker incarnation, fencing epoch and commit ID. They answer different questions. Restarting a process must not reuse a worker incarnation, and retrying a task must not change the logical identity of a destination operation that is meant to deduplicate.

An invocation revision pins its definition and relevant input/output contracts. Automatic retries have new attempts. An explicit rerun/resume revision can reference earlier successful outputs but does not mutate those successes.

Required invariants:

1. Only the current claim can accept a task outcome.
2. A successful invocation result is immutable within its execution revision.
3. A retry or rerun cannot overwrite an earlier attempt's history.
4. A materialization/check refers to the outcome bundle and exact evidence that created it.
5. Accepted trigger progress retains all resulting durable request intents.
6. A discovery hint, staged object or imported event cannot grant execution or publication authority.
7. Uncertainty about an external effect is not converted into “nothing happened.”
8. An acknowledged backend commit must survive the failures the deployment claims to tolerate.
9. Publication and retention preserve every object reachable from supported active or historical roots.
10. Resource exclusion claims identify the scope and the actual resource that enforces fencing.
11. Extraction progress advances only with accepted output references or an explicit completed-empty result; target consumption has a separate confirmed boundary.
12. Schema interpretation and ordered readiness refer to the selected versions/evidence, not a mutable latest label.
13. Once-only admission and manual recovery holds survive lease expiry and run/attempt changes; releasing a hold does not itself authorize another execution.
14. Task admission validates accepted worker capabilities and effective task routing; reassignment cannot reset task authority, predecessor evidence, retry budgets or protected admission.

The failure model includes process termination, host loss, long pauses, delayed or duplicated requests, acknowledgement loss, temporary backend unavailability and concurrent workers. It assumes correctly authenticated participants following the protocol and a backend meeting its advertised guarantees. A worker with unrestricted authority to maliciously rewrite storage is a different trust model.

## 2. PostgreSQL implementation

### Claim

Within a short transaction, validate the registered worker incarnation, accepted capability revision and effective task routing, then select compatible eligible work using a row lock; assign a fresh attempt and increment the task's epoch; set owner, lease deadline and dispatch intent; and commit. A queue may use FOR UPDATE SKIP LOCKED with bounded polling. Do not use a queue read as a consistent snapshot of the whole DAG.

Resource admission, once-only authorization and ordered-predecessor checks that govern dispatch belong in the task-claim transaction, locking relevant records or validating their expected revisions in a consistent order. Do not consume once-only admission for a task rejected before dispatch by an upstream gate. Database locks are not held while user work executes.

Default native asset producers reserve overlapping declared output scope, including whole-asset versus slice conflicts. Give that scope its own generation; completion validates it along with task ownership. Task-local epochs cannot fence another producer of the same resource. Materializations first reported after execution are attributed historical facts, not evidence that pre-execution exclusion occurred. Any managed promotion still needs normal conflict validation.

Use a durable READY state or revalidate the necessary mutable prerequisites under the appropriate transaction boundaries. Successful predecessor outcomes referenced by the immutable execution revision remain immutable. Cross-run asset lookups must pin versions rather than read an unqualified “latest” at different times.

### Renew

Update only when invocation, attempt, owner incarnation and epoch still match. Use backend time for eligibility where practical; timing is not the sole guard on publication. A failed renewal causes the worker to stop admitting new effects and attempt a safe stop/reconciliation, but the native completion predicate remains necessary even after a successful renewal.

### Complete

Persist managed artifacts durably before publishing references. In one transaction, verify ownership and allowed state, accept the immutable result bundle, record terminal attempt state, materializations/checks and outgoing durable events, and update any applicable native publication pointer. A resource- or asset-scoped expected-parent rule belongs in this same transaction if it is part of the acceptance contract.

A routine task-route or capability edit does not invalidate an already admitted result solely because its policy revision is older. Validate the task's current claim and its recorded admission; explicit revocation uses the ordinary fencing/recovery transition.

If the response is lost, lookup by commit ID and exact invocation/attempt identity. Do not start a new attempt merely because the client did not see success.

### Expiry and takeover

A short transaction decides that a claim is eligible for recovery, fences the previous epoch and records the next action. If automatic repeat is permitted, managed outputs or retry-safe work may create another attempt. Once-only/manual recovery policy instead preserves the dispatch history and durable scope hold; no replacement is authorized merely by timeout. For an external job, it may create reconciliation work. The expired claim does not prove that old computation has stopped.

The database's own durability/HA configuration must preserve acknowledged commits. An advertised failover mode that can lose acknowledged commits cannot preserve the same no-forgotten-outcome claim without additional constraints.

### Triggers

Lock or compare the trigger cursor revision. Commit the accepted evaluation, cursor, permitted catalog mutation and request outbox together. Give run requests stable namespaced keys and compare payloads on replay. Dispatchers create or locate the same logical run, then mark delivery, without assuming delivery and external execution are one transaction.

## 3. Local SQLite implementation

Use short transactional writes and the same logical identities and predicates. Running task bodies outside transactions allows concurrent local execution even though SQLite serializes writers.

Qualify local filesystems and durability configurations by capabilities and tests. The current exact btrfs/host policy should not remain the product definition of “local disk.” SQLite WAL requires same-host shared-memory coordination; copying its files into object storage or a network share does not make a supported multi-host database.

Use SQLite as the local coordination implementation rather than building another raw-file state engine. Keep the public commands, evidence predicates, holds and checkpoint outcomes aligned with PostgreSQL; backend-specific concurrency and durability qualification remains necessary.

## 4. Incremental progress, ordering and manual recovery

### 4.1 Accepted source progress

An extract reads a declared bounded source interval and prepares immutable files outside the native transaction. At completion, validate task/resource ownership and the expected source-checkpoint revision, then accept the result, exact output references, schema observations, next checkpoint and outgoing events together. A successful empty interval uses the same boundary with an explicit no-change result and no invented materialization. File absence alone is not that result.

A stale or losing attempt cannot advance the checkpoint independently. Lost native acknowledgement is resolved by the accepted commit/operation identity. A source query's timestamp bounds are not automatically a complete change log; preserve its actual cursor/snapshot contract. Source capture may advance independently of load because the accepted batches remain retained and discoverable.

### 4.2 Sparse inputs and confirmed consumption

Select exact accepted batch/materialization versions at an identifiable database cut, with consumer/target incarnation, processing policy, pinned schemas and ordering. Do not infer pending work from directory listings or maximum timestamps. Two loaders cannot both independently claim the same consumer/input application unless the declared processing contract explicitly permits it. The input-set manifest can remain compact and bounded.

Retain a stable logical destination operation ID across recovery. The destination operation and its deduplication/receipt must be tied together by the destination's own transaction or trustworthy reconciliation capability. A merge commit followed by a lost acknowledgement is not safely resolved by a control-database transaction alone.

After destination confirmation, atomically accept the native outcome, exact consumed-input set and any reported target materialization. Consumption may be confirmed without a changed target data version or new materialization. Keep separate progress for other consumers and target rebuilds. Retention protects accepted pending inputs; expiry produces an explicit gap rather than a false consumed record.

Retain admission bindings for each protected logical consumer/input-version application, not only for a grouped load's operation ID. If O1 admitted B1, grouping B1 with B2 in a new O2 does not make B1 eligible again. Confirmed consumption, established non-start or explicit repeat/reprocessing authorization must resolve that binding. Changing batch size, run ID or code packaging cannot reset it. A deliberate processing/consumer generation change is an explicit reprocessing decision, not an incidental new identity.

### 4.3 Ordered admission

An ordering definition identifies stream/group, versioned ordering dimension, initial boundary, required predecessor rule and success predicate. Examples are previous calendar day per region, or previous required accepted batch in a source-ordered stream. Sparse batch order and dense scheduled-window coverage are different contracts. Record explicit handling of successful empty intervals, failed/missing predecessors, late or corrected batches and predecessors outside the current selection.

Check the required predecessor evidence and reserve this dispatch in the same native transaction, using stable accepted outcomes and appropriate row locking/revision validation. If the preceding work is unresolved/running/held, wait. If its required condition is definitively unsatisfied, apply the configured wait-for-repair, skip or fail-before-execution action. Failure is attributed to upstream/policy, with no claim that user code ran. Whole-target write exclusion remains independently necessary for mutable targets.

Persist the matched evidence and decision reason. A new run, backfill, alternate worker or changed batch selection cannot silently bypass the same ordering scope. Repaired predecessors can satisfy a later resume/replan revision without erasing prior outcomes. Initial seeding or deliberate skip-over is an explicit policy/operation, not an inference from an absent row. Do not treat a single-thread concurrency limit as a chronology guarantee.

Define the unit of ordered acceptance. Strict per-partition or per-batch accepted success requires separate invocations, or explicitly supported accepted checkpoints, before subsequent units start. The planner cannot satisfy B3's prerequisite with an unexecuted B1 inside the same group. An explicitly grouped operation may instead check its external predecessor and use a declared internal application/atomicity contract; it does not claim separate predecessor acceptance between the group's members. Explain this distinction when expanding a backfill or batch selection.

### 4.4 Once-only admission and durable holds

Two records serve different purposes. A once-only admission record remembers that execution for a protected identity may have started. A recovery hold reserves the affected write scope while the previous operation remains unresolved. Both live in PostgreSQL/SQLite; neither is a long-lived database lock or merely a worker heartbeat.

Configure the admission identity deliberately: once per logical operation for recurring mutable targets, or once per asset/partition for a write-once scope. It must not change just because the run or attempt ID changed. Successful or empty completion can release exclusion while retaining admission history. If a new source interval or selected batch application is a legitimate distinct operation, its stable identity reflects that. A target rebuild or explicit repeat is a separately authorized decision.

Atomically admit a protected operation before dispatch can occur. A crash after authorization but before an observed start is conservatively unresolved. A retry of an ambiguous spawn/submission request must not issue another physical dispatch unless the executor can safely deduplicate that same operation. The guarantee is about RustFlow/executor-controlled dispatch; arbitrary retries hidden in user code or an incompatible remote service are outside it.

Once effects may have begun, lease expiry, normal RetryPolicy, selected rerun, backfill, new runs and definition edits cannot clear the admission/hold. A known post-dispatch exception does not prove no effects. Preserve the hold on restart/restore until resolution. Unrelated work can continue, and safe readers of retained immutable versions need not be blocked by an unrelated write hold.

Reserve declared asset/partition write scopes before dispatch, including optional materialization targets. Whole-asset scope conflicts with its slices. For multi-asset execution, admission/resolution covers the complete non-subsettable invocation; do not repeat another protected output while trying to recover one member. Dynamic scopes must be reserved before their effects, through the common task API.

### 4.5 Supported operator resolution

Expose list, inspect and resolve operations in CLI/SDK. Record actor, action, explanation, old operation/attempt, affected scopes and new resource generation atomically. Existing identities and adapter recovery hooks supply the evidence; users should not manually modify database rows or author a proof object.

- Completed/reconciled: accept the confirmed result/consumption without repeating execution; retain once-only admission history.
- Established never started: explicitly return the protected operation to eligible state when that conclusion is justified.
- Stopped and assessed: resolve effects and release exclusion as appropriate; permission for another execution is an explicit additional action.
- Unresolved: keep the hold and show its reason.
- Abandon/cancel: stop future work while retaining unresolved-effect information and holds still needed to protect the resource.

A release must not silently wake a queued retry. A deliberate repeat after possible execution is an exception to literal at-most-once behavior, recorded as a new authorization. Releasing native state does not stop a paused process or delayed remote request; strict resumption needs the prior operation reconciled or prevented from acting at the destination. An override accepting possible overlap/duplication is labeled accordingly.

### 4.6 Discovery, cancellation and fair progress

Durable submitted work, ready/blocked state, trigger outboxes and pending consumption records are the source of truth. Notifications and worker heartbeats are hints. Repair missing projections and use bounded polling/fair selection so a missed wakeup cannot lose work. No peer network or permanent RustFlow leader is needed; no progress occurs while every worker/timer is stopped.

Cancellation is a native intent plus explicit per-task outcome/recovery handling. Database arbitration defines the race with accepted completion. Physical stop depends on the executor; cancellation never automatically releases an unresolved manual recovery hold or erases once-only admission.

### 4.7 Task capabilities, routing and domain ownership

Register a stable logical worker/profile identity separately from its fresh process incarnation, accepted supported task definitions/revisions and execution capabilities. Backend-visible registration answers compatibility queries without an inbound worker network. Deployment-controlled registration and normal permissions define trust; self-reported labels do not establish security isolation.

Resolve one task route deterministically. Eligibility intersects supported task definitions, the configured task selector and required execution compatibility. No asset-to-worker rule or worker asset-ownership record is introduced. An indivisible MultiAsset function stays one task; a task group may route its independently executable members. Plain tasks, checks, sensor/schedule evaluations and recovery/control tasks use explicit or documented default profiles.

Worker policies may select named groups rather than list every task. Expand all members under the specified direct/recursive membership rule; union allowed groups, apply explicit exclusions, then intersect the remaining hard constraints. Reject unresolved conflicting routes. The accepted group/membership revision is part of admission evidence and participates in claim/update arbitration; changing a group neither changes pinned business code nor retroactively revokes admitted work.

Group expansion deduplicates selector overlap, rejects cycles/missing references and explains incompatible members. It does not create extra execution requests or hide selected tasks solely because current workers cannot execute them.

Claims and routing/capability updates must linearize in one order using appropriate locking or revision validation. A stale cached route cannot admit work after the applicable policy changes. Preserve pinned business definitions/inputs when refreshing queued placement. Impossible configuration is explained; temporary lack of eligible capacity queues work. Hard restrictions cannot be widened by preference, work stealing or timeout.

Optional ownership uses a stable task-domain key, owner incarnation, monotonic generation and active/draining state. Each invocation has one domain. Explicit assignments or a versioned HRW mapping propose desired placement; the backend accepts the actual grant. Validate active ownership and task admission atomically, including all existing lifecycle predicates. An old domain generation cannot admit new tasks. [S28]

Validate that an owned domain has a possible worker profile compatible with all of its assigned task requirements. Reject incompatible grouping with an explanation to split routes, supply a compatible profile or use shared mode. A compatible owner that is temporarily offline is a different, queued condition. Reject duplicate live use of an explicitly named worker slot unless an explicit replacement disables old admissions and applies normal task drain/recovery.

Ordinary transfer stops new admissions, drains existing work into completion or its defined recovery state, then activates the replacement generation. An explicitly configured handoff with tasks still active must retain their individual claims: a new domain owner cannot duplicate those tasks, and domain transfer alone cannot reject a valid task completion. Explicit task revocation advances task authority and records recovery separately. A missed heartbeat is not proof that user code or external requests stopped. [S13]

Changing worker, pool, domain, routing key or policy does not change canonical operation/input/consumer/order identities, retry budgets or holds. Do not use queue repartitioning or a fresh worker to create new repeat permission. Recovery tasks may inspect unresolved work elsewhere without authorizing another execution. Retain generation history across restore.

Local scheduling, batch claims and connection reuse are optimizations over durable state. Every execution has committed task admission first; success is accepted durably before acknowledgement or use as predecessor evidence. An owner cannot keep the only copy of pending work or accepted outcomes in memory. Preserve backend commit durability and bounded fairness; ownership does not make all tasks in a domain independent or force single-threaded execution. [S30]

WORKER-PLACEMENT.md supplies the configuration model, handoff behavior, performance comparisons and WP01-WP18 acceptance scenarios. These contracts govern tasks only; asset semantics remain in their existing sections.

## 5. History publication and retention

### Export from SQL to Parquet

Reserve exact pending events under a batch ID in a short transaction. Retain batch membership durably. Write immutable Parquet files, validate their identity and publish a small accepted manifest/registry entry. Then acknowledge the exact batch.

A database sequence is not a commit-order cursor: transaction A may allocate ID 10, transaction B allocate and commit ID 11, and A commit later. Advancing an exporter watermark to 11 would miss A. Use per-row pending/exported state or a genuine commit-ordered mechanism.

The manifest registry and batch IDs must survive compaction. Otherwise a batch published before a crash, then compacted, could appear absent and be exported twice when acknowledgement resumes.

### Readers and compaction

Readers pin a manifest generation. Compaction builds new files, verifies row/event identity preservation and conditionally publishes a replacement generation. Retain original files while a supported reader or pending operation can reference them.

Physical duplicate rows from a replay must not become duplicate logical events. Avoid unnecessary duplicates by deterministic batch publication; retain event IDs as a recovery check. A direct directory glob is not an authoritative dataset view when uncommitted files or superseded compaction files can coexist.

Late events append to the relevant historical partition. Discovery follows committed batch manifests, not event time or the current directory date.

### Garbage collection

Trace accepted outcomes, active attempts/checkpoints, incomplete submissions, export batches, pinned snapshots and retained historical roots. Age is a policy parameter, not proof that an object is unreachable.

Before removing uncommitted attempt data, establish that the corresponding attempt can no longer publish. Never delete an active authority record and later create a fresh epoch zero at the same key. Retain restore boundaries and explicitly document history/artifact retention separately.

## 6. Failure matrix

| Failure | Required observable result |
|---|---|
| Two workers claim one task concurrently | One claim wins; the loser refreshes. |
| A worker pauses, loses its claim, then returns | Its old native completion is rejected. |
| Completion succeeds but the acknowledgement is lost | Lookup returns the accepted commit; no new attempt is inferred. |
| Artifact upload succeeds before result acceptance fails | Artifact remains staging/orphaned; no false materialization. |
| Remote submit succeeds before acknowledgement is lost | Lookup/reattach or UNKNOWN; no blind duplicate submission. |
| Retry delay spans worker shutdown | Original eligibility time and retry budget remain. |
| Task exception follows provisional semantic yields | No unintended accepted materializations. |
| MultiAsset physical writes partially succeed | Native bundle policy and external uncertainty stay distinct. |
| Two sensor evaluations read one cursor revision | At most one advances that revision. |
| Trigger commit succeeds before dispatch stops | All accepted requests remain reachable. |
| Run creation succeeds before dispatcher acknowledgement | Stable request ID finds the same run. |
| Catalog projection lags behind accepted trigger changes | Dependent requests wait or use a correctly scoped accepted view. |
| Ready index update is lost | Reconciliation discovers the authoritative work. |
| A rerun starts while old successful results are consumed | New revision; old referenced result remains immutable. |
| Cancellation races completion | Defined per-task winner; run intent is not falsely reported as completed cancellation. |
| Resource claim expires while old work continues | Native fencing holds; physical exclusion is not falsely asserted. |
| Exporter advances while an earlier transaction is uncommitted | No event is skipped by an allocation-order watermark. |
| Parquet export publishes before acknowledgement is lost | Same logical batch is acknowledged on replay. |
| Compaction races a reader or export recovery | Pinned files and batch-commit evidence remain available. |
| Late lineage events arrive for an older date | Ingestion and history include them without timestamp-cursor loss. |
| A control database is restored while old nodes exist | Restore remains inactive/new incarnation; no fencing or admission identity rollback. |
| Backend becomes unreachable | No unverified publication; stop/reconcile effects according to contract. |
| Extract completes empty | Accepted interval/checkpoint/schema evidence remains; no fake landing materialization. |
| Extract checkpoint races completion | One atomic result/checkpoint transition wins; no cursor skips unaccepted files. |
| A newer empty poll follows an unconsumed batch | Backlog selection still discovers the pending accepted input. |
| Confirmed load changes zero rows | Exact consumer progress can advance without inventing a new target materialization. |
| Prior required day fails | Later days wait, skip or fail-before-execution according to policy across nodes/runs. |
| Prior day completes empty | Task-success and materialization predecessor conditions give their configured distinct results. |
| Once-only task loses its worker lease | Admission history and recovery hold persist; no automatic second dispatch. |
| New run/backfill targets a held scope | Admission remains blocked; new run IDs cannot bypass the hold. |
| Completed once-only operation is requested again | Retained admission prevents automatic repeat. |
| Operator releases exclusion without retry authorization | A queued repeat does not start. |
| Previously admitted B1 is regrouped with B2 | B1's retained consumer/input admission still blocks unauthorized repeat. |
| Strict predecessors fall inside one proposed load group | Split ordered acceptance units, or use an explicitly different grouped-operation policy. |
| Worker capabilities exclude the selected task revision | Claim is rejected with a compatibility explanation; no dispatch/admission is consumed. |
| A task route changes while a claim is attempted | Claim and policy activation have a defined transactional order. |
| A stale task-domain owner returns | No new admission under its old epoch; any current admitted task uses its own completion authority. |
| Routine reassignment leaves an admitted task active | Its claim survives as specified; replacement ownership alone does not duplicate or invalidate it. |
| A worker/pool change targets a held task | Protected admission and manual hold remain; placement is not retry authorization. |

Model-check bounded state-machine interleavings and run integration fault tests against PostgreSQL and SQLite. Their logical policy outcomes should agree; local SQLite tests do not prove PostgreSQL isolation/failover behavior. Test artifact upload/acceptance and external-destination reconciliation boundaries separately.
