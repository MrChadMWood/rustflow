# Worked design review: incremental extract and merge

**29 November 2026 | Revision 3.1 scenario retained in revision 3.2 | Design example, not implemented behavior**

This case applies the architecture to two ordinary tasks, extract and load, and three assets: source_table, landing_batches and target_table. It incorporates the user's follow-ups: PostgreSQL is the shared ACID coordination layer; SQLite supports local execution/testing without PostgreSQL; S3 stores artifacts and history. An asset or partition may require durable manual recovery after interruption instead of automatic repeat execution.

## 1. Model the actual work

| Entity | Role and identity | Recorded evidence |
|---|---|---|
| source_table | Stable, usually externally managed asset | Observed schema, source cursor/snapshot context, read bounds and observation time |
| extract | Ordinary task with optional landing output | Execution outcome, accepted source-range coverage, checkpoint and zero or more output references |
| landing_batches | One logical asset with sparse poll-time/batch partitions | Each accepted batch's materialization ID, logical poll key, immutable file manifest and written schema |
| load | Ordinary task consuming an exact selected batch set | Selected inputs/schemas, transform revision, destination operation identity and confirmed consumption |
| target_table | Independent asset; unpartitioned is valid | Resulting state/materialization when reported, observed schema, prior-target context and merge provenance |

Poll time groups the landing data; it is not automatically the source change cursor or the target partition key. A partition can contain several files. A target can use a different partition definition or none at all. No specialized extraction/maintenance execution engine is introduced.

For repeated or concurrent polls, use a stable logical poll identity and an unambiguous partition key. Do not rely on a process's formatted local clock being unique. A deliberate corrected materialization of the same logical partition gets a distinguishable accepted version.

## 2. Success, no change and materialization

The following are separate facts:

- The task executed successfully.
- A bounded source read completed and explicitly reported no changes.
- An asset materialization was accepted.
- Its logical data version changed.
- A downstream consumer confirmed application of particular inputs.

An empty extraction in this scenario succeeds, records its source observation and completed range, may advance its extraction checkpoint, and emits no landing materialization or placeholder file. Absence of files alone does not establish a completed empty poll. Ordinary optional output omission, unattempted work, failure and an interrupted read remain distinguishable.

A deliberately written zero-row dataset can be a real materialization under a different output contract. Materialization also does not imply a new logical data version: a refresh can reproduce equivalent content. Conversely, schema observations can change without materializing data. RustFlow uses the task/adapter's reported results and declared contract rather than guessing from file count or row count.

| Event | Execution/coverage | Landing materializations | Load decision |
|---|---|---|---|
| Poll P1 captures changes | Succeeded; examined range retained | B1 accepted | B1 is eligible for a consumer that has not applied it |
| Poll P2 completes empty | Succeeded; explicit no-change range retained | None | A current-poll materialization gate is false |
| P2 is empty but B1 is still pending | P2 remains successful and empty | B1 still exists from P1 | A backlog-based gate can load B1 |
| Poll P3 sees a source schema change and no rows | Succeeded; new schema observation | None | A schema-change policy may run; a new-batch policy does not |
| A poll fails or disappears before acceptance | Failed or unresolved | Staged objects do not count | Resume/reconcile according to recovery policy |
| Load confirms an already-applied or no-op batch | Succeeded; exact batch consumption confirmed | Input remains retained history | Consumption can advance without a new target materialization |

The UI should show successful empty coverage separately from missing, failed, unresolved, materialized and consumed coverage. An explicit no-change poll should not appear as a failed asset production or a request to manufacture an empty file.

## 3. Configurable gates and historical satisfaction

Use native predicates over accepted evidence for both downstream conditions and historical satisfaction. The proposed names below describe semantics, not a frozen SDK API:

| Predicate | Meaning |
|---|---|
| task_succeeded(subject, scope) | A compatible accepted execution satisfies this exact requested scope |
| materialized(asset_selection, scope) | Qualifying accepted materializations cover the requested selection |
| data_version_changed(asset_selection, baseline) | The accepted logical data version differs from the specified baseline |
| unconsumed_materializations(asset, consumer) | Accepted eligible input versions exist that this consumer has not confirmed applying |
| schema_changed(asset, baseline) | Accepted schema evidence changed relative to the chosen observation/version |

Predicates may compose with checks, freshness and familiar task trigger rules. Define any/all semantics for selected partitions, the observation cut, and the evidence that satisfied the condition. A producer still running means the result may be pending; a closed, successful empty poll can make its current-poll materialization condition definitively false.

This gives two useful load policies:

1. **Current-poll chaining:** after this extract succeeds, run load only if this poll accepted landing materializations. Otherwise mark the optional downstream step skipped with a reason.
2. **Drain accepted backlog:** run load whenever accepted, eligible, unconsumed landing batches exist, including batches from earlier polls. An independent asset-triggered load does not need the latest unrelated extract to succeed.

The second is generally the better continuous ingestion arrangement. The first remains useful for one selected DAG run. An empty new poll must never erase an older pending batch.

Historical satisfaction uses the same evidence vocabulary. An accepted empty poll may satisfy a task-success policy for that same poll request; it does not satisfy a policy requiring a landing materialization. It cannot satisfy tomorrow's poll. A retained materialization can satisfy a data requirement without re-running its producer, subject to input availability, compatibility and scope.

Keep the accepted execution state truthful. A false materialization predicate does not rewrite a successful optional-output task as failed. Authors can separately declare required outputs when omission should fail completion. Task-success history also cannot invent a missing file for a required data input. An explicit rerun remains an instruction to execute, subject to recovery holds.

These decisions are produced by normal planning and shown by explain/dry-run. Authors should not construct separate proof documents.

## 4. Schema history at each boundary

Retain a canonical schema description or immutable schema reference, a stable native schema identity, the available source/type-system identity, and provenance. A content fingerprint is useful for identity but does not prove semantic compatibility.

| Boundary | Capture when available |
|---|---|
| Source read | Schema observed for the actual read/cursor/snapshot, not today's unrelated catalog schema |
| Landing write | Schema actually written in each accepted batch, including added extraction metadata columns |
| Load input | Each selected batch's schema and the reader/normalization contract |
| Target read/write | Schema observed before the merge and the resulting schema; actual state/version references where exposed |

Reuse schema descriptions by identity instead of duplicating a full schema on every poll. Keep history; the catalog's current schema is a projection over that evidence. Unknown or conflicting schema evidence stays visible.

Schemas need not match across assets. Extraction may add a capture timestamp; load may rename fields or cast types. Historical batches may have different schemas. Read them using their pinned schema/reader contract, not a mutable latest-schema field.

The loader can declare compatible additive changes, explicit normalization, quarantine, or failure according to user requirements. Detecting a new column does not authorize RustFlow to alter a warehouse table. Source schema changes during a paginated scan and target DDL during execution follow the adapter's consistency/compatibility contract; the engine cannot invent one global snapshot.

An empty poll can still publish a source schema observation. A schema-only change should therefore be visible even when neither landing files nor a target materialization are produced.

OpenLineage's SchemaDatasetFacet can carry field structure. Its _schemaURL identifies the metadata facet format, not the user's table-schema version. DatasetVersionDatasetFacet identifies a data/store version, which is also distinct. Native schema history and compatibility decisions belong to RustFlow. [S22]

## 5. Three separate kinds of progress

| Progress | What it establishes | When it advances |
|---|---|---|
| Trigger cursor | An evaluation and its durable requests were accepted | With the trigger evaluation/outbox transaction |
| Extraction checkpoint | A source range was successfully captured or explicitly found empty | With accepted extract completion and exact output references/empty result |
| Consumer progress | A particular target/consumer confirmed applying exact input versions | After destination application or authoritative deduplication/reconciliation is confirmed |

Capture immutable batch files before accepting the extract result. In one short PostgreSQL/SQLite transaction, compare the extraction checkpoint revision, validate task ownership, accept the result and output references, advance the checkpoint, and record events. A losing/stale attempt cannot advance the checkpoint independently. Reading source data and writing files happen outside that transaction.

An extraction checkpoint can advance while loading is delayed because the accepted batches are durable. Loading failure does not require re-extracting them. Their retention must protect outstanding consumers or explicitly report an expired-input gap.

"Updated since the last poll" needs a source-specific contract. Retain the query/stream identity, lower/upper bounds, boundary rules and available snapshot/change-sequence evidence. Poll wall-clock time alone does not establish completeness. Timestamp ties, late commits, repeated updates and hard deletes need source or adapter semantics; a timestamp/primary-key pair does not universally solve them. Source change positions or declared overlap-and-deduplicate queries are options, not a new mandatory CDC service.

## 6. Sparse batch consumption and merge correctness

Resolve a bounded set of accepted, eligible, unconsumed materialization identities from the control database at a recorded cut. Pin exact versions, file manifests, schemas and any required order. Do not discover authoritative work by listing files or advancing to the greatest poll timestamp.

If polls P1 and P3 produce batches and P2 is empty, a load can consume B1 and B3 without inventing B2. Failed, incomplete or never-observed P2 is a different coverage fact. An unpartitioned target remains one asset and can accept the results of arbitrarily many input partitions.

Consumption is scoped by consumer/target incarnation and processing policy. Retrying the same logical load uses the same destination operation identity. A second target has separate progress. A target rebuild or deliberate transformation revision uses an explicit reprocessing policy. Corrected materializations of one partition remain distinguishable from already-consumed versions.

Protected admission also follows each logical consumer/input-version application across grouping. If operation O1 admitted B1, a new operation O2 over B1 plus B2 cannot bypass B1's retained admission by using a different operation ID. Confirm consumption, establish that it never started, or explicitly authorize repeat/reprocessing before B1 becomes eligible. Changing batch size, run ID or code packaging does not supply that authorization.

Loading into an unpartitioned mutable target reserves that target's write scope even if its inputs are different partitions or its output materialization is optional. Existing admission prevents concurrent native writers; it does not establish the business order of updates.

Declare whether batches must be applied in source order, whether rows carry monotonic source versions guarded by the merge, or whether the transform is order-independent. Serial execution can still apply B2 before B1 and regress a row. Batching several updates for one key also needs deterministic source preparation. RustFlow should retain and honor the declared policy; it should not prove arbitrary SQL correct.

For illustration, assuming source_version is a trustworthy per-entity ordering and selected_rows is prepared deterministically:

    MERGE INTO target_table AS t
    USING selected_rows AS s
    ON t.id = s.id
    WHEN MATCHED AND s.source_version > t.source_version THEN
      UPDATE SET value = s.value,
                 source_version = s.source_version
    WHEN NOT MATCHED THEN
      INSERT (id, value, source_version)
      VALUES (s.id, s.value, s.source_version);

This is illustrative SQL, not a universal adapter or idempotence guarantee. Engines differ; uniqueness, nulls, nondeterministic expressions and triggers still matter. PostgreSQL documents ordered WHEN evaluation and errors for some repeated target matches. [S26]

A load that changes zero rows may still confirm that its entire selected input set was applied or deduplicated. Record consumption independently of materialization emission and row-change metrics.

### Destination commit and recovery

The control database's ACID transaction does not atomically commit an unrelated warehouse. A practical destination-capable adapter can apply the merge and record a stable operation ID in the same destination transaction, then report that receipt to RustFlow. Recovery looks up that ID before repeating the operation. Native completion then accepts the confirmed consumption and any reported output evidence.

If the destination lacks a trustworthy lookup/deduplication contract, a lost acknowledgement leaves uncertainty. Retain the affected write hold and reconcile according to policy. Merely choosing a MERGE statement or passing an operation ID that the destination ignores does not close that failure window.

## 7. Ordered windows and batches

Configure ordering as a native prerequisite, not merely a worker-concurrency limit. Define the ordering group, dimension, predecessor relation, first boundary and evidence that counts as predecessor success. For daily windows, use calendar order from the pinned timezone/partition definition. For an asset partitioned by day and region, order days within each region while permitting different regions to run concurrently.

An illustrative policy, not a finalized configuration API:

    ordering:
      group_by: [asset, region]
      dimension: day
      predecessor: previous_required_partition
      satisfied_by: task_success
      on_unsatisfied: skip

The satisfaction basis can instead be accepted materialization, confirmed input consumption, or an explicit composition with successful no-change coverage. The response to a definitively unsatisfied predecessor can be wait-for-repair, skip, or fail-before-execution.

| Required predecessor | Successor behavior |
|---|---|
| Still running, pending or manually held | Wait; do not assume a successful or empty predecessor |
| Failed, and policy is wait | Remain blocked for repair/reconciliation |
| Failed, and policy is skip | Record a skip caused by the required predecessor; do not execute user code |
| Failed, and policy is fail | Record an upstream/policy failure and fail the requested execution accordingly; user code did not run |
| Succeeded without materialization | Pass a task-success condition; do not pass a materialization requirement |
| Repaired by an accepted compatible result | Resume/replan can make successors eligible while retaining the earlier decision history |

Define where the chain begins and how retained history satisfies predecessors outside the selected range. Selecting Tuesday alone must not bypass an unresolved required Monday. A missing predecessor is not silently treated as the start. A declared starting boundary or explicit operator seed can establish the first eligible partition.

For sparse landing data, choose deliberately between previous calendar opportunity and previous required emitted batch. An empty Tuesday need not fabricate B2 before Wednesday's B3 can load. Conversely, a dense daily completeness policy can require positive evidence that Tuesday was examined or applied successfully. A skip is not automatically a successful execution; configure successful no-work evidence separately if it should satisfy the chain.

Check admission across runs and workers in PostgreSQL/SQLite. Pin the relevant membership/coverage cut and ordering evidence. Late or corrected historical batches follow an explicit reprocessing/source-version policy; they cannot silently rewrite the order of already accepted applications. Daily order also does not replace target-write exclusion or the destination's own row-version/transaction rules.

Choose the ordering unit explicitly. If B3 requires B1's accepted consumption before it can start, plan separate invocations or explicit accepted checkpoints. A grouped load cannot claim its still-unexecuted B1 already satisfied that prerequisite. An explicitly grouped atomic application can check only the predecessor outside the group and follow its declared internal order; that is a different policy. For strict daily success, the planner should normally separate the days rather than silently weakening the condition.

## 8. Optional manual recovery for assets and partitions

An asset or partition can forbid automatic repeat execution and require manual recovery after execution may have started. This is a first-class scheduling/recovery policy, enforced for all native writers of that scope across retries, reruns, backfills and new runs.

Keep two scopes explicit. A mutable target normally permits new logical batch applications but forbids automatically repeating the same operation. An immutable asset partition may instead permit only one automatic execution for that partition. Applying that latter policy to an unpartitioned target intentionally prevents later automatic loads, so it is a different author choice.

Persist a once-only admission record before dispatch can occur, keyed by the configured scope and logical operation independently of run/attempt IDs. Retain it after successful or empty completion; otherwise a new run could bypass the rule. The separate recovery hold protects the affected write scope while the prior operation's effects remain unresolved. A crash after dispatch authorization but before an observable start is conservatively held.

A worker lease determines who may report a native outcome. A durable recovery hold determines whether another attempt may start against the affected scope. The hold does not expire with the lease and is not released by a worker restart, idle exit or ordinary RetryPolicy. Known failure after dispatch also does not automatically authorize a repeat under this policy.

Reserve declared write scope before dispatch. Whole-asset scope conflicts with its partitions; a task touching several scopes follows the most restrictive applicable recovery policy. An uncertain multi-output operation retains its affected holds until resolution. Dynamic writers reserve newly discovered scope before performing the corresponding effects.

Supported resolution actions should be ordinary CLI/SDK operations:

- Confirm/reconcile that the prior operation completed and record its result without executing it again.
- Confirm that it did not start, or was stopped and its effects assessed; deliberately authorize another attempt.
- Keep the hold while investigating.
- Cancel/abandon future work while retaining unresolved-effect information and any hold still needed to protect the asset.

Record the actor, reason, prior attempt, chosen action and new resource generation in one native transaction. Resolving/releasing a hold does not silently authorize a waiting retry; permission for another execution is a separate explicit part of the resolution. Operation identifiers and records are supplied by RustFlow; users need not edit database rows or produce bespoke proof artifacts. Explain blocked runs and list outstanding holds.

Releasing a hold does not terminate an old process. An override while the prior outcome is unknown explicitly accepts possible overlap or duplicate effects and does not satisfy the strict policy. Manual recovery guarantees that RustFlow does not autonomously launch a replacement; it cannot make arbitrary user code, remote retries or uncoordinated external clients execute exactly once. If literal one execution forever is required, reconcile or abandon after dispatch; authorizing a new attempt is an intentional exception.

## 9. Transform lineage with existing metadata

Record lineage as an incremental update: selected landing batch versions and the prior target context contribute to the resulting target state. If MERGE reads target_table, it is both an input and output with the same stable asset identity. Before/after versions and the execution distinguish states. This is temporal provenance, not a cyclic task dependency.

The latest delta is not a full reconstruction of the target's entire contents. Where the destination cannot expose a version or snapshot, preserve observed/query context and its limitation.

| Information | Standard OpenLineage representation | Native requirement |
|---|---|---|
| Input/output schemas | Schema dataset facets | Retain schema identity/history with exact observations and batch versions |
| SQL and dialect | SQL job facet, using a supported facet version | Capture or reference the actual statement/template and engine context |
| Precise dataset/field edges | Lineage Job/Dataset facets where supported; column-lineage facets | Respect explicit-edge precedence and preserve provenance |
| Copied/computed output values | DIRECT transformation lineage | Producer/integration supplies the relationship |
| Match and filter influences | INDIRECT relationships such as JOIN/FILTER | Keep influence separate from value derivation |
| Read/write subsets | Partition, location or supported predicate subset facets | Keep exact accepted batch membership and consumption natively |
| Ordered MERGE branches and assignments | SQL preserves the text; no standard structured MERGE contract in the examined facets | Optional small transform metadata/custom facet |

The current Lineage Job facet can avoid falsely connecting every input to every output and takes precedence over overlapping legacy column-lineage information. The importer should honor that behavior while retaining raw evidence and older event compatibility. [S23-S25]

For the example, copying s.value to target.value is value lineage; matching s.id against t.id is a match influence; comparing source versions is a predicate influence. Existing target values may survive unchanged. The precise subtype interpretation of MERGE branch guards is producer-specific. Do not label join keys as the source of every output value.

A small optional native transform description can retain operation, complete match expression, known equality-key pairs, ordered branch conditions/actions, assignments, dialect, definition revision and capture method. Export it through a namespaced custom facet only when structured detail is wanted. Keep the complete predicate: a list of keys cannot represent every ON expression.

Store schema/transform definitions once by identity and reference them from execution evidence. Accept metadata from existing instrumented tools or direct declarations; automatic SQL parsing is optional. Parsing coverage and declared-versus-observed provenance stay visible. OpenLineage support does not automatically discover every predicate, prove uniqueness/idempotence or provide per-row attribution. Protect query text and parameter values using normal artifact/access policies. [S27]

## 10. Acceptance cases for this scenario

| Case | Required result |
|---|---|
| W01: successful empty poll | Execution succeeds; completed source range is retained; no landing materialization is invented |
| W02: same history, different predicate | Task-success satisfaction is true; required-materialization satisfaction is false for that poll |
| W03: future poll | A prior empty success cannot satisfy a different source interval/request |
| W04: empty poll with backlog | A backlog policy still discovers earlier unconsumed batches |
| W05: sparse P1/P3 inputs | An unpartitioned target accepts B1/B3 without a fictitious B2 file |
| W06: schema-only source change | New source schema observation is visible without a new landing materialization |
| W07: mixed historical schemas | Loader binds each batch schema and applies its declared normalization/compatibility policy |
| W08: concurrent extraction | One checkpoint revision wins; stale output references do not advance source progress |
| W09: source captured, load fails | Accepted batches remain pending and retained; source progress is not confused with target progress |
| W10: destination commit, lost acknowledgement | Lookup/reconcile finds the prior operation, or the target stays held; no unsupported blind replay |
| W11: no-op merge | Confirmed input consumption advances even without changed rows/new target materialization |
| W12: late/corrected batch | Identity-based pending selection discovers it; ordering/reprocessing policy is explicit |
| W13: competing target writers | Same target scope arbitrates; input partition differences do not bypass it |
| W14: manual recovery and worker loss | Lease expiry does not release the durable asset/partition hold |
| W15: manual policy and new run | RetryPolicy, rerun, backfill and a new run cannot bypass the existing hold |
| W16: manual resolution | Completed result can be reconciled without repeat; deliberate retry is recorded and fenced |
| W17: transform provenance | Match influences, value derivations, SQL and optional branch metadata remain distinguishable |
| W18: local and shared modes | SQLite and PostgreSQL satisfy the same logical outcomes; PostgreSQL concurrency receives backend-specific testing |
| W19: completed once-only scope | New runs cannot repeat its execution automatically; new logical operations remain possible only under the configured operation-scoped policy |
| W20: release without retry permission | Hold resolution does not implicitly dispatch a queued repeat; a deliberate exception is recorded separately |
| W21: failed prior day | Later days wait, skip or fail-before-execution as configured, including when started by another run/node |
| W22: empty prior day | Execution-based and materialization-based ordering produce distinct configured decisions |
| W23: sparse versus calendar order | An absent batch for a proven empty poll does not become a fictitious required file; dense completeness still uses explicit coverage |
| W24: selection boundary and repair | Selected later days cannot bypass required earlier failures; resume reevaluates repaired predecessors without erasing history |
| W25: regroup a previously admitted batch | A fresh group/operation ID cannot repeat protected B1 without resolution or explicit authorization |
| W26: strict predecessors within a group | Planner splits accepted ordering units or requires an explicitly grouped policy; unexecuted members are not successful predecessors |

These are proposed acceptance requirements. This review executes no task, SQL MERGE, backend conformance test or fault injection.
