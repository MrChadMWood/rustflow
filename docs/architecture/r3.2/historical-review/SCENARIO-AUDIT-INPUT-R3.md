# RustFlow incremental extract/load scenario: independent semantic audit

**29 November 2026. Review only; no implementation or plan files changed.**

## Scope and evidence

This audit reviews the supplied proposed plan against one scenario: an ordinary `extract` task reads updates from `source_table` since its previous accepted poll, optionally produces immutable files for `landing_batches` grouped by poll time, and an ordinary `load` task consumes those batches and MERGEs into `target_table`. The target may be unpartitioned. Source, landing and target schemas evolve independently. A successful empty extraction creates neither a landing file nor a materialization.

References below identify the inspected documents under `/workspace/scratch/a5c699ad9641/review/scenario-input/rustflow-plan-review-2026-11-29/`:

- **R:** `REVISED-PLAN.md`.
- **P:** `PROTOCOLS.md`.
- **S:** `SEMANTIC-DETAILS.md`.

All recommendations below are design analysis of those documents. No RustFlow product code, product test, database, or failure injection was executed. OpenLineage syntax is outside this audit.

## Conclusion

The scenario fits the existing task/asset/partition model. It does not justify another execution engine, a special extraction task class, or mandatory detailed proof objects. The plan already supplies most necessary guarantees, but several are not explicitly composed for incremental work. Eight small clarifications would make the scenario reviewable and testable.

**High** below means the omission can cause incorrect readiness, missed changes, stale target data, or unsafe recovery when implementing this scenario. It does not imply an architectural rewrite. **Medium** means ambiguity affecting history, observability, or compatibility.

| ID | Severity | Actual gap | Smallest amendment location |
|---|---|---|---|
| F1 | High | Downstream gates and historical satisfaction are not explicitly selectable on the same task-success versus materialization basis | R §§6.1, 7.2, 8.5; S §§4–5 |
| F2 | Medium | Zero outputs does not by itself establish a successful empty source interval; sparse absence lacks a scenario-level explanation | R §§8.2–8.3; S §§3, 6–7 |
| F3 | High | Asset schema metadata is not explicitly pinned to each observed/materialized version and resolved input | R §§8.1, 8.6; S §§2, 8 |
| F4 | High | Trigger progress is specified, but extraction progress and target consumption are not explicitly separate checkpoints with different commit conditions | R §8.4; P §§2, 4.6; S §7 |
| F5 | High | Sparse pending-batch selection, revised batches, and consumer acknowledgements lack a precise identity/cut rule | R §§7.2, 8.3; S §§5–6 |
| F6 | High | Existing producer exclusion does not specify application order or make arbitrary MERGE replay safe | R §§5.3, 8.1; P §§2, 4.8; S §5 |
| F7 | High | Existing atomicity limits need one explicit extraction/merge checkpoint crash example | P §§2, 4.3–4.8, 6; S §3 |
| F8 | Medium | Incremental transformation provenance needs to distinguish a target update from a full rebuild | R §9; S §§2, 4 |

## What is already covered and should be preserved

Do not report these as absent:

1. **Success without a materialization.** Ordinary return is success unless a different completion contract was selected; optional outputs do not promise complete asset coverage. S explicitly says that a plain task can succeed without a materialization and an omitted optional output is not an empty materialization. [R §§6.1, 8.2; S §3]
2. **Execution and data identity remain separate.** Unpartitioned assets, independently bound slices, repeated materializations of one coordinate, and distinct materialization/data/storage identities already exist. The target does not need a synthetic poll-time partition. [R §§8.1–8.3; S §2]
3. **Input resolution and actual reads are different evidence.** Exact retained inputs, compatibility decisions, source-attributed observations, and checks against exact versions are already explicit. [R §§7.2, 8.5, 9; S §§2, 4–5]
4. **Native output conflicts already have a default.** Overlapping declared writes serialize; whole-asset writes conflict with slices; resource generations are distinct from task epochs; uncertain external writes retain relevant holds. [R §8.1; P §2, “Claim”; P §4.8]
5. **External effects are outside the native transaction.** Staged files are not accepted materializations, stale completions are rejected, and a committed warehouse mutation followed by a lost receipt remains a recovery problem. The plan does not promise exactly-once arbitrary SQL. [R §5.3; P §§2, 4.3–4.4; S §3]
6. **Sparse selection, accepted membership cuts, and explicit missing-input behavior are foundations.** The remaining work is to apply them to an emitted-batch stream rather than silently assume every poll-time partition contains data. [R §8.3; S §§6, 8]

## F1 — Make gates and historical satisfaction use explicit evidence predicates

**Severity: High.** R §6.1 defines trigger rules over durable task outcomes. S §4 defines richer readiness. S §5 distinguishes control-only historical success from usable data inputs. R §7.1 requires a positive reuse decision. These are consistent, but they never explicitly state the user's requested choice: downstream eligibility and previously-satisfied work may each be based on successful task execution or qualifying materialization.

The choice must not mutate a task's already accepted terminal state. An extract may be `succeeded` with no landing output; its materialization gate is still unsatisfied. A required output adapter that fails before accepted completion remains an execution failure under that declared completion contract: a Python function returning is not necessarily the whole task completing. Existing required-output contracts remain available.

**Minimal amendment to R §6.1 / S §4:**

> Keep execution completion separate from downstream readiness and requested asset coverage. A dependency or work-selection policy may require a matching successful task execution, a matching accepted materialization, or a declared composition with checks/freshness. Specify the subject, selected scope and evidence cut; reuse the same predicates for current-run gating and historical satisfaction. These are policy decisions over retained facts, not new task terminal states. A successful optional-output task can satisfy an execution gate while failing to satisfy materialization coverage. Actual value inputs must still resolve to usable retained values, or to an explicitly permitted empty/optional binding.

**Minimal amendment to R §7.2 / S §5:**

> Historical satisfaction identifies the accepted execution or materialization that satisfies this exact request and records compatibility, scope and policy. An unrelated prior success cannot satisfy a new source interval or selected batch set. Task-based satisfaction does not fabricate missing files; materialization-based satisfaction does not require a fresh producer run when an eligible retained version already exists. Explicit rerun remains an instruction to execute the selected work, rather than automatically reusing it.

Small metadata suffices: the existing policy identity, matched execution/materialization reference, requested selection and decision reason. No additional user-authored proof document is needed.

**Edge cases:** reuse of the previous empty poll for that same accepted source interval is legitimate under an execution predicate; it cannot satisfy tomorrow's poll. A deleted landing file can leave execution-history satisfaction true while blocking a required data binding. A new run's reuse record should point to the old success, rather than claim new code executed. Skipped, failed, never attempted and successful empty polls remain different facts.

## F2 — Record empty-poll evidence without creating an empty asset

**Severity: Medium.** S §3 already rejects treating optional absence as an empty materialization. The missing clarification is positive evidence of an empty, completely examined range and how to expose sparse coverage.

**Minimal amendment to S §3 / R §8.2:**

> An accepted poll may report that its bounded source interval was examined successfully and produced zero output batches. Retain that small execution result or observation with the source interval and cursor revision; do not create a landing materialization. Zero reported outputs alone does not prove no source changes: distinguish an explicitly reported empty scan, optional output omission, unresolved/incomplete observation, and failed execution. These facts can use existing results, observations and metadata.

The completion of an empty source interval is a data-source claim from the task or adapter, not something RustFlow can derive from the absence of files. If the query was incomplete, timed out, or covered an unknown source cut, the empty claim is not established.

**Minimal amendment to S §6 / R §8.3:**

> Expected poll opportunities and actual landing materializations are distinct coverage. A landing batch stream may be sparse even with a regular poll schedule. Show successful empty coverage separately from unattempted, failed, unknown, and required-but-missing coverage. No expected file is invented for a no-change poll unless the asset's explicitly chosen coverage contract requires one.

**Edge cases:** a genuinely written zero-row file can be a real materialization under a different output policy; this scenario deliberately creates none. A source observation can be fresh while the target's data is old. An empty extraction at the current tick does not imply there are no older unconsumed landing batches. A materialization-triggered load can remain unrequested after an empty poll; an execution-triggered load may run and drain existing backlog or successfully process an explicitly empty selection, according to its declared input policy.

## F3 — Pin schema evidence to versions and inputs, including empty observations

**Severity: High.** R §8.1 names schema metadata and S §2 has versioned inputs/observations, but the documents do not say which schema a historical batch used or whether an empty poll can discover a schema change. Internal history-format evolution and imported lineage-schema retention do not resolve user-dataset schema evolution.

**Minimal amendment to S §2 / R §8.1:**

> Preserve observed or reported schema identity/content with the asset version or observation to which it applies; bind input interpretation to the selected version and relevant schema/reader contract. The current catalog schema is a projection, not a replacement for historical schema evidence. Source, landing and target schemas are separate: record a transformation's reported correspondence rather than assuming equality. Unknown schemas stay unknown.

**Minimal amendment to S §8, “Resources and I/O”:**

> A zero-row poll may still report a source schema observation without a materialization. An input set can contain batches with different pinned schemas; the loader or user transform declares compatibility/normalization behavior and reports the target schema or revision actually used. Schema detection and adaptation are optional ordinary task/adapter behavior, not automatic rewriting of arbitrary user SQL.

This can be one reference to retained schema metadata per batch/version, rather than verbose column-level provenance for every task. Source schema observations should retain the scan/snapshot/cursor context available to the reader. If schema changes during a multi-page scan, the adapter either supplies the relevant per-page/batch interpretation or follows its declared failure/restart/compatibility behavior; the orchestrator cannot invent a single consistent source snapshot.

**Edge cases:** source adds a column on an empty poll; landing has no new version but the source observation changes. The next batch and an older retained batch have different schemas; replay must not parse both using today's catalog schema. Target schema changes after planning; the loader must revalidate the relevant actual write contract or reject/replan, not silently change the selected historical meaning. A target with no discoverable version can retain observed schema plus time/source and honestly report its weaker evidence.

## F4 — Separate source progress, trigger progress and target consumption

**Severity: High.** R §8.4 / S §7 / P §2 “Triggers” correctly specify accepted evaluation progress and durable requests. That is not yet an extraction checkpoint or a guarantee that the target applied a batch.

**Minimal amendment to S §7 / R §8.4:**

> A trigger cursor tracks accepted evaluation/request progress. An incremental task may also keep an explicit source-consumption checkpoint, advanced only with the accepted result that covers the selected source range, including a successful empty range. A downstream consumer tracks its own confirmed application of exact accepted input batches. Source extraction can advance while loading is delayed; a trigger cursor or extraction cursor cannot certify target consumption. Use the existing revisioned checkpoint/outcome mechanism with separately scoped identities, rather than coupling these lifecycles.

**Minimal amendment to P §2 “Complete” and corresponding S3 aggregate guidance:**

> When accepted task progress includes a checkpoint advance, compare its expected revision and accept the new checkpoint, result and referenced output set at the same native authority boundary. Two attempts reading one source checkpoint cannot independently advance it. A source extraction advance must not precede durable acceptance of its emitted batch references, or its explicit completed-empty result. The equivalent S3 design must place this decision under one scoped authority root or use an explicitly recoverable protocol.

The native transaction is short; reading the source and writing immutable files happens before it, as in the existing managed-artifact design. No database transaction is held across arbitrary user work.

**Source-boundary qualification:** “Since the previous accepted poll” must refer to the source's declared cursor semantics, not automatically the previous task wall-clock completion time. Retain lower and upper bounds and boundary rules, query/stream identity, and any available snapshot/change-sequence identity. Poll time is a landing grouping key, not proof of source completeness. Timestamp ties, late commits, late-arriving updates and deletes require the source connector/user query's own contract; stable change sequences or explicit overlapping rescans and deduplication are examples, not universal guarantees. A `(timestamp, primary_key)` ordering alone does not solve every late-commit or repeated-update case.

**Edge cases:** an empty successful bounded poll can advance extraction progress. A failed or incomplete scan cannot advance beyond unaccounted changes. Two consumers have independent target-consumption state. A target rebuild/reset needs a new target incarnation or deliberate consumption-state reset. Loading failure does not roll back extraction progress; the unconsumed accepted batches must remain retained or loss must be explicitly surfaced.

## F5 — Define sparse batch selection and consumption by accepted identities

**Severity: High.** S §§5–6 already demand retained inputs, stable cuts and ordering. For this scenario, those rules need an explicit emitted-batch interpretation.

**Minimal amendment to S §6 / R §8.3:**

> A consumer of a sparse batch asset may select accepted, eligible and not-yet-consumed materialization identities at a recorded cut, then pin the exact input set, versions and order. Such selection does not require nonexistent files for empty poll intervals. Required missing references remain errors; an explicitly resolved empty selection is different from failed or incomplete discovery. Discover batches from authoritative accepted records, not an object-directory listing or the greatest poll timestamp.

**Minimal amendment to S §5 / R §7.2:**

> Consumption records identify the consumer/target scope, input batch/version and intended processing revision. Retrying the same logical operation reuses that identity; an intentionally changed transform or rebuild follows an explicit reprocessing policy. New materializations of an existing poll partition remain distinguishable. A consumer records only the inputs whose application or destination deduplication has been confirmed, regardless of whether the application changed rows or reported a new target materialization.

A bounded list or existing checkpoint structure with exact membership is sufficient. The design does not require a new universal consumption-ledger service. A stable batch manifest may represent several files. Physical rewrites/compaction must not accidentally cause logical replay or skip a genuinely new batch; use the producer's declared identity/equivalence contract, not a path string.

**Edge cases:** an older poll partition is accepted after a newer one; it remains discoverable. An input batch deleted before loading is unavailable rather than “already consumed.” The same partition gets a corrected materialization; an ID based only on partition key would incorrectly suppress it. A run sees no new batches but old pending batches exist; the selector must honor its backlog scope. Failed older batches cannot be skipped merely by advancing to the largest successful batch timestamp. Allocation-order IDs are not automatically commit order, as P §5 already warns for export.

Retention should treat outstanding consumer selections/checkpoints as references under P §5's existing reachability model. If a deployment deliberately expires unconsumed data, it must report that gap rather than claim end-to-end completeness.

## F6 — State the limits of MERGE ordering and concurrent loader exclusion

**Severity: High.** Whole-target exclusion and resource generations are already specified. Repeat execution of an arbitrary MERGE and correct ordering of historical versions are not implied by them.

**Minimal amendment to R §8.1 / S §5:**

> A load into an unpartitioned mutable target reserves that target's declared write scope, even when its inputs are distinct poll partitions or output materializations are optional. Existing native exclusion controls overlap, not the business ordering of updates. The user/adapter declares whether selected batches must be applied in source order, use source-version conditions in the merge, or are order-independent. An older rerun or changed transform does not silently become the target's newest accepted meaning; use explicit reprocessing/promotion policy and retain the selected inputs and target context.

The task may enforce source ordering or row-version conditions in ordinary user code/SQL. RustFlow only needs to retain and honor the declared admission/order contract; it must not attempt to prove arbitrary SQL idempotent. Stable deduplication keys protect a logical operation only when the destination enforces or authoritatively reconciles them.

**Edge cases:** batch B2 changes entity X to version 2 and B1 later changes it back to version 1; serial execution alone permits the wrong order. A MERGE that increments a field, invokes nondeterministic expressions, or receives duplicate keys within a batch is not automatically replay-safe. A retry uses the same logical destination operation ID; an intentional semantic revision must not be incorrectly deduplicated as the old operation. Two different RustFlow tasks writing the same target use its common scope, not their task-local epochs. Uncoordinated external writers and a stale worker whose destination ignores fencing remain outside native physical exclusion, as the current plan already states.

## F7 — Add a scenario-specific crash boundary, without promising distributed atomicity

**Severity: High.** The general rules in P and S §3 are correct. An example should eliminate the likely mistaken implementation: update one “last processed” timestamp after both tasks and assume that it covers all failure windows.

**Minimal amendment to P §6:**

> For incremental extraction, durable files written before native acceptance remain staging; no source checkpoint advance or load eligibility follows from their existence. Accept source progress and exact output references together, including an explicit empty outcome. For target loading, a warehouse commit and native consumption acknowledgement are separate unless the actual destination contract makes the relevant effects atomic. After destination success and lost native acknowledgement, reconcile by a stable destination operation identity or a destination-transactional consumption marker; otherwise preserve unknown effects and the affected conflict hold. Never equate a native task retry or rejected stale receipt with rollback of the MERGE.

| Crash point | Required result under the proposed existing model |
|---|---|
| Poll starts; source read fails or is incomplete | No completed-range claim and no checkpoint advance beyond accepted coverage |
| Landing files uploaded; native poll acceptance fails | Files remain staging/orphaned, extraction cursor unchanged, no load-ready materialization |
| Poll outcome plus checkpoint commits; acknowledgement lost | Lookup/replay returns the same accepted result and batches, including an empty result |
| Poll accepted; load request dispatch lost | Existing outbox/reconciliation rediscovers pending accepted batches |
| Load has a known failed destination transaction | Do not acknowledge affected input batches; retry follows the declared effect policy |
| Destination MERGE commits; native receipt lost | Reconcile/deduplicate using supported destination evidence, otherwise unknown; no blind inference of rollback |
| Native consumption acknowledgement commits; response lost | Replay finds the same application decision; no new logical application is inferred |
| A stale loader returns after takeover | Reject stale native completion; preserve/reconcile any real target effect that may already have happened |

A supported integration may write a consumed-batch marker in the **same destination transaction** as its MERGE, then record the native receipt afterward. This is an optional destination capability and ordinary helper pattern. It does not require holding the native coordination transaction during the warehouse query, distributed two-phase commit, or a new SQL executor. If the marker and MERGE are separate destination transactions, the extra crash window remains.

## F8 — Keep incremental transformation provenance small and truthful

**Severity: Medium.** R §9 and S §4 already distinguish declared, supplied and observed evidence. The scenario adds one important nuance: merging delta batches updates an existing target, so the newest target state is not necessarily derived solely from the newest files.

**Minimal amendment to R §9 / S §4:**

> For incremental writes, record the selected input versions and transform definition/configuration reference, and distinguish append/upsert/update from full replacement. Retain the prior target version or observed target context when available; do not imply that the entire resulting table was rebuilt exclusively from the current delta inputs. Per-output and column mappings may be supplied as concise attributed metadata or adapter evidence. Unknown reads, schema mappings and row-level effects remain unknown.

The minimum useful chain is `source_table` observation/range → accepted `landing_batches` version(s) → load invocation/transform revision → target update/version or effect receipt. Existing run IDs, task definitions, asset bindings and source-code references provide most fields automatically. One optional structured transformation description or SQL/source reference is preferable to requiring a verbose proof for ordinary functions. If SQL text is recorded, use the existing secret/redaction policy.

**Edge cases:** a no-change poll can contribute a source/schema observation without creating an outgoing landing materialization edge. A load consuming batches of two schemas reports its own normalization, not an assumed schema identity. A versioned prior-target dependency is a temporal relationship and should not be mistaken for a same-version DAG cycle. If the target supplies no stable snapshots, preserve a write receipt/observation rather than fabricate an immutable target version.

## Compact acceptance scenarios

These are specifications to add beside R §14D–F and S §12, not claims of passing tests.

| ID | Setup/action | Required observable result |
|---|---|---|
| X01 | Extract accepted source range `(c0,c1]` with no changes and optional landing output | Task succeeded; completed-empty range retained; cursor `c1`; no file or materialization; execution gate true and materialization gate false |
| X02 | Reuse X01 for the same range, then request `(c1,c2]` | Task-based historical satisfaction can reuse X01 only for the compatible original request; new interval requires new evidence |
| X03 | Run a materialization gate with one eligible retained batch and no new producer execution | Gate may pass under declared historical policy; exact retained batch is supplied; no fabricated new producer success |
| X04 | Optional output omitted without an explicit completed-empty claim; repeat with failed and never-started polls | Distinct histories; none acquires a completed-empty source-range claim from file absence |
| X05 | First two polls are empty, third emits two files in one accepted batch | Landing coverage is sparse; one accepted batch/manifest identifies both files; load does not wait for invented first/second-poll files |
| X06 | Empty current poll while an older accepted batch is pending | Execution-gated load can drain its declared backlog; absence of a new current batch does not mark old work consumed |
| X07 | Source schema changes during a zero-row poll; next batch has new schema; older batch retained | Source schema observation retained without landing materialization; each later input resolves its own schema and declared reader contract |
| X08 | Target schema changes between planning and MERGE | Loader applies its explicit compatible revalidation/adaptation or fails/replans; it cannot silently reinterpret pinned batches |
| X09 | Two extracts read one checkpoint revision and attempt completion | At most one compatible next checkpoint/result is accepted; rejected/stale files do not become accepted input; retry does not skip a source range |
| X10 | Extraction succeeds repeatedly while loading is stopped | Extraction progress advances independently; exact pending accepted batches remain discoverable/retained; target consumption stays unchanged |
| X11 | Older poll partition accepted late; corrected materialization of an already-loaded partition appears | Both remain distinguishable and discoverable; explicit reprocessing policy decides corrected data; max-poll-time logic cannot silently skip them |
| X12 | Select three batches, one missing file, with an explicit optional empty-input policy | Missing required selected file blocks; optional-empty policy does not convert a broken selected reference into empty input |
| X13 | Two loaders process different landing partitions into the same unpartitioned target | Existing whole-target write scope serializes native writers; input partition differences do not permit target overlap |
| X14 | B2 updates a key to version 2 before B1 to version 1 | Declared input ordering or destination source-version condition prevents stale final data; without such a contract the system does not claim order-safe MERGE |
| X15 | Retry one logical MERGE after destination commit/native acknowledgement loss | Destination dedup/transactional marker or authoritative lookup resolves it; unsupported case remains unknown rather than blindly double-applying |
| X16 | Explicitly rerun an old batch with revised transformation or rebuild a reset target | New semantic request/target incarnation is visible; prior consumption does not silently suppress intended work; target admission and order policy still apply |
| X17 | MERGE confirms already-present rows and changes none | Selected batches may be confirmed consumed under the declared destination contract even if no new target materialization is emitted |
| X18 | Kill after landing upload, after poll acceptance, after destination MERGE, and after native load acknowledgement | Each point produces the corresponding result in F7; no end-to-end atomicity is inferred from a single native transaction |
| X19 | Inspect latest target lineage after many incremental loads | Last delta inputs are shown as inputs to that update; prior target context/earlier updates remain discoverable rather than implying a complete rebuild |
| X20 | Reuse historical task success after its landing artifact is deleted | Execution record remains successful; a required file consumer blocks with missing retained data; no fake empty or materialization success |

## Recommended integration size

Add a short scenario subsection and link it from the existing execution, selection, partition, checkpoint and lineage sections. The minimum public concepts remain: ordinary task completion; separately selected evidence predicates; optional output bindings; versioned inputs and schema metadata; explicit checkpoints; exact accepted batch selections; and existing effect/retry contracts. Checkpoint CAS, resource admission and atomic bundle acceptance should extend the common transitions already proposed. Avoid a new extraction engine, universal SQL planner, automatic schema migration service, mandatory row-level provenance, or mandatory independent verification of every user assertion.

## Addendum — Durable once-only admission and human-supported recovery

**Later user direction, 29 November 2026.** Shared ACID state and coordination use **PostgreSQL**; **SQLite on one host** supports local/testing use without PostgreSQL. S3 is an artifact/history location, not a coordination authority. This supersedes the audit's references to extending the optional S3-only protocol. The scenario conclusions are unchanged; checkpoint, admission, hold and result decisions can use the existing short SQL transactions.

### Minimal contract

Allow asset/partition configuration to select **no automatic repeat after possible dispatch**, with a durable recovery hold. This policy is stronger than `max_retries = 0`: a fresh run, backfill, resume, automation evaluation, changed definition, or replacement worker must not bypass it.

Two existing kinds of state need a precise role:

- A **once-only admission record** remembers that the protected logical work was authorized for execution, even after it finishes. It prevents a new run from automatically repeating the same work.
- A **nonexpiring write/recovery hold** prevents conflicting work while that execution may still be running or its effects remain unresolved. Normal confirmed completion can release exclusion without erasing the once-only record. Interruption after possible dispatch leaves the hold for explicit operator resolution.

These can be fields/rows in existing task, checkpoint and resource-admission records. They do not require a new worker lifecycle or a user-authored proof document.

### Identity and scope

Define the protected scope independently of run and attempt IDs: stable asset identity plus partition (or whole asset), and the declared logical work generation if the asset allows repeated distinct operations. Policy inheritance and overlapping whole-asset/slice rules apply across all native producers in the deployment. A new run, task name, code revision or partition-definition revision cannot silently reset an existing hold or once-only decision.

For a literal “execute this asset/partition only once automatically” configuration, successful completion consumes that permission; later automatic materialization requests are already satisfied or blocked according to their separate satisfaction policy. Deliberate operator-authorized reprocessing creates a recorded new authorization. An empty optional-output success still consumes the execution permission: no materialization does not mean no code ran.

For recurring unpartitioned `target_table` MERGEs, distinguish **whole-target exclusion** from **the batch/application identity allowed one automatic execution**. If once-only admission is configured literally for the whole target with no finer work identity, subsequent automatic loads are intentionally prohibited. A declared batch/application identity permits distinct loads while sharing one target conflict hold; it must not be an arbitrary fresh run ID that defeats deduplication.

### Dispatch boundary and precedence

In one short authority transaction, validate prerequisites and all protected scopes, reserve them, and durably consume the automatic execution authorization **before user code or remote dispatch may start**. Only the holder of that authorization may dispatch. A lost dispatch acknowledgement is “possibly started,” not permission to send again. Remote dispatch redelivery requires a destination that deduplicates the stable operation identity; otherwise do not redeliver automatically.

A crash after this marker but before actual execution can leave work unexecuted and held. That loss of automatic progress is intentional: absence of completion is insufficient evidence that execution never started. A reservation can be automatically cleared before this boundary only when the protocol establishes that no dispatch was possible and invalidates every old start grant.

The protected policy overrides ordinary `RetryPolicy`, automatic lease takeover, from-failure continuation, and missing-materialization repair. Known exceptions after possible dispatch also consume the automatic allowance, even when the task appears retryable. Other independent tasks continue normally. Worker heartbeats/leases still support liveness detection; expiry does not expire the durable hold or grant a second execution. Cancellation intent, a missing heartbeat and zero output records are not confirmations that the old process stopped.

After a task enters recovery-required state, read-only status lookup may gather evidence automatically, but the protected hold is released through an explicit operator resolution. Normal, undisputed completion of the original accepted attempt can still close its hold through the ordinary completion transaction.

### Small resolution surface

An inspection should show the affected asset/partitions, original attempt and operation identity, last known state, external handle/receipt if available, blocked work, and the consequences of each action. One structured recovery action with an optional note is sufficient.

| Resolution | State change and allowed next action |
|---|---|
| **Completed / reconciled as applied** | Attach the available original operation result/effect receipt through normal reconciliation; close uncertainty and release exclusion. Keep once-only history. Do not execute again or invent missing materializations. |
| **Stopped / abandon remaining work** | Record observed stop/terminal evidence and the chosen disposition of partial effects. Release exclusion when that evidence or an explicit operator decision supports it. Keep the used authorization; do not automatically retry. “Stopped” does not mean effects were rolled back. |
| **Established never started** | Re-arm the original work only if all prior dispatch/start grants are invalidated and available evidence establishes no execution occurred. Mere absence from a remote job listing is insufficient when a delayed request may still arrive. Record the resolution. |
| **Authorize another execution** | Record explicit operator approval for one further attempt/linked generation, the affected scope, and treatment of remaining uncertainty. Preserve prior history and stable destination deduplication identity when this is the same logical operation. Atomically replace the prior hold/authorization; do not open an unprotected gap. |

Releasing an exclusion hold and authorizing execution are separate decisions. A release alone must not silently cause a waiting backfill or retry loop to repeat protected work. If one UI action intentionally performs both, its review must say so. A broad “unlock” must not erase previous effects, consumption state or the completed once-only record.

**Guarantee wording:** RustFlow can promise that it authorizes no second automatic execution of protected work and retains its hold across interruptions. Physical at-most-once execution additionally depends on the dispatch/destination boundary. A human-authorized repeat after uncertain execution is an explicit exception to strict at-most-once execution; it cannot be described as preserving that stronger guarantee. Human unlocking does not prove an old local process, remote job or delayed request is dead. Destination fencing/deduplication or confirmed termination can provide stronger protection where supported; otherwise the operator action acknowledges the unresolved possibility of duplicate or overlapping effects.

### Multiasset, optional outputs and required failure cases

Reserve all affected protected scopes together, using the existing common ordering/transaction. If any output of a non-subsettable invocation forbids automatic repeat, the whole invocation cannot be automatically rerun. A subset-safe producer may isolate separately authorized work only through its existing declared subset contract. Optional materializations do not make the write target optional for admission: declare/reserve `target_table` before MERGE even when it may emit no output record. Newly discovered write scope must be reserved before mutation. The policy governs declared/cooperating work and cannot fence arbitrary uncoordinated external writers by itself.

| Case | Required result |
|---|---|
| Two runs/backfills request the same protected partition | One automatic authorization; the other explains the existing decision/hold |
| Worker dies after dispatch marker, before code starts | Durable hold remains; no automatic retry despite probable zero effects |
| MERGE commits, then worker dies before native receipt | Hold survives all worker restarts; inspect/reconcile or explicitly authorize repeat |
| RetryPolicy allows five retries; protected task raises once | No second automatic execution after dispatch; reason names the stronger asset/partition policy |
| Original lease expires, old worker later resumes | No automatic takeover execution; stale native completion remains fenced; operator unlock is not evidence of physical termination |
| Task returns successfully with no optional materialization | Execution permission consumed; normal hold closes; materialization-based repair does not bypass once-only policy |
| Non-subsettable multiasset writes A then fails before B | Hold/effect uncertainty covers relevant declared scopes; no automatic full-task retry |
| Operator chooses “stopped” or release without repeat | No second execution is dispatched merely because a waiting request exists |
| Operator authorizes retry while old job's fate is unknown | History records an authorized repeat and its uncertainty; system does not claim strict physical at-most-once |
| New definition, schedule occurrence, or target reset is proposed | Stable scope and explicit work-generation policy determine eligibility; incidental revision IDs cannot erase protected history |

**Suggested plan insertion:** one policy paragraph in R §6.2, one shared-scope paragraph in R §8.1, and durable admission/recovery transitions in P §2. The acceptance cases extend existing failure/recovery projects. No S3 CAS coordination, universal effect verifier, or mandatory verbose recovery dossier is needed.
