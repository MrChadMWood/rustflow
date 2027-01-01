# The store contract

This crate is the boundary between the single task lifecycle (`flow-engine`) and a
database. Its backends are `flow_store::v2` (SQLite) and `flow_store_postgres::v2`
(PostgreSQL); every engine command of the shipped `flow-local` binary
(`flow-cli/src/bin/local_preview/engine.rs`, `deployment.rs`) and the worker loop
(`flow_runtime::exec`) run over it. The route-based stores beside it are frozen.

A command is always the same five steps:

```
begin(intent) -> load_*(...) -> decide (pure, in flow-engine) -> apply(mutations) -> commit
```

A backend implements `Store` and `Tx` and nothing else. It never decides: it locks, loads
the rows a context names, writes the mutations it is given and reports whether the commit
took effect. A rule that seems to need backend code is a missing field in a context or a
missing mutation, and belongs in this crate.

| File | Owns |
| --- | --- |
| `src/rows.rs` | Row types and the state vocabularies (one spelling, used by the schema's CHECKs) |
| `src/tx.rs` | `Store`, `Tx`, the contexts, `Mutation`, `StoreError`, `CommitOutcome` |
| `src/schema.rs` | The table description, its SQLite and PostgreSQL renderings, the format marker |
| `src/memory.rs` | The reference implementation: serial, deterministic clock and identifiers |
| `src/testkit.rs` | `Controlled<S>`: clock offset, commit faults and lost hints over any store |
| `src/read.rs` | The one reader: dialect-rendered statements over a backend `Session`, bounded snapshots for export and inspection (a snapshot also holds each run's pinned selections (`run_partition`) and input slices (`asset_input`), and the domains and bindings in scope: every one in a deployment scope, those the run's selections, records and pins name in a run scope), history reservations over `event_outbox`, and the deployment's `VersionKey` (redacted `Debug`, never serialized) that keys the published value and outcome IDs |
| `src/run_list.rs` | `Tx::list_runs` for SQLite and PostgreSQL over the same `Session`: one page of runs with each run's state derived in SQL from its invocations, open `input_unavailable` records and tombstone (the rule `RunState::of` states for memory and inspect), filtered by flow and state, in run-key order or newest first by `(created_at_ms, run)` over the index `run_created` (`run_flow_created (flow, created_at_ms, run)` for one flow's runs); a keyset page bound makes pages stable while runs are created or removed |
| `src/history.rs` | History run manifests over the same `Session`: `reserve_runs` resumes the one open `history_run_batch` or reserves the manifests of finished runs whose every outcome is in an acknowledged outcome batch, under the lock `rustflow/history-runs`; a batch stops at `RUNS_BATCH_ROWS` rows (invocations, pinned input slices and per-slice records), always taking one run; a manifest also carries the run's pinned selections, input slices and per-slice records (`RunRecord`: coverage, commit, slot, order key and each check's verdict), appended to its digest only when present so an unpartitioned run keeps its digest; `batch_manifests` renders them from the members' rows, checked against the reserved digests; `batch_domains` gives each `(domain, revision)` the batch's runs pinned, with the definition then and a static or dynamic domain's members at that revision (a revision's membership never changes); `acknowledge_runs` pins the batch's file once; `runs_pin` answers for a removed run's tombstone. `history/packs.rs`: compaction generations (format 221): `unpacked` lists acknowledged unpacked outcome batches by reservation, `publish_pack` records one pack as the next generation under the lock `rustflow/history-compact` only while the generation is the one the compactor read and every member is still acknowledged with the same pin and unpacked, `generation`, `acknowledged` and `pack_of` serve a reader's pinned page. `history/evaluations.rs`: the `automation_evaluations` dataset (PT-10b): `reserve_evaluations` resumes the one open `history_evaluation_batch` or reserves the next `limit` evaluations above the first due automation's `exported_evaluation` (a live automation once that many wait, an ended one's remainder), under the lock `rustflow/history-evaluations`; `batch_evaluations` reads its rows; `acknowledge_evaluations` pins the file and moves the watermark to the batch's last evaluation in one transaction, once |
| `src/automation.rs` | Automation's loads and writes over the same `Session`: the `automation`, `automation_request`, `automation_evaluation` and `automation_member` rows, due and pending discovery, and `finished_runs`, the run condition's anti-join over `run_flow` (finished runs of a flow without a request of the automation keyed by the run) |
| `src/partitions.rs`, `src/partitions/rows.rs` | Partitions' rows, vocabularies and `PartitionMutation`, with their loads and writes over the same `Session`: domains, definitions and members (`load_partition_members` after an ordinal, `load_partition_members_last`, `load_partition_member_at` one key, all at a revision), an asset's binding, a run's pinned selection, an invocation's pinned input slices (`asset_input`), slice records (`load_slice_records`, the newest record per key; `load_slice_range`, by `order_key`; `load_unrequested_materializations`, the record feed of an automation, keyed by `record_key`), history evaluation batches and the export watermark |
| `src/orders.rs`, `src/orders/rows.rs` | Ordering's rows, vocabularies and `OrderMutation`, with their loads and writes over the same `Session`: streams, units (facts, never verdicts), operator marks, order members and guard 9's decisions; `load_gate`, the bounded read of one gate's standings; `WakeGated`, the blind wake of gated invocations |
| `src/sources.rs` | Sources (CAP-01, format 224) over the same `Session`: `SourceRow` (revision, cursor, the flow and task of the newest poll, the newest reported schema digest), `SourcePollRow` (one accepted `batch`, `empty` or operator `reset` poll at the revision it made, with its commit or actor, cursor, `range_doc`, gap, schema digest, `schema_changed` and landed count) and `CaptureMutation` (insert a poll and advance its source, written under the source's scope anchor, lock 8); `load_source`, `load_sources`, `load_source_polls` and `load_source_poll` (by source and revision, or by commit for a replay) |
| `src/limits.rs` | Named limits (R32-M4-02): the `named_limit`, `limit_reservation`, `limit_throttle` and `limit_waiter` rows, `LimitMutation`, guard 7's evidence types (`LimitSlots`, `LimitEvidence`) and their loads and writes over the same `Session`; `memory/limits.rs` is the reference implementation |
| `src/consumers.rs` | Consumers (CAP-02): the `consumer` and `application` rows, `ConsumerMutation`, the pending and unconsumed queries (a value record of the asset with no `admitted`, `confirmed` or `skipped` application of the consumer's generation, at or after its `start`, under `versions: latest` only the newest of its slice) and their loads and writes over the same `Session`; `Tx::lock_consumer` takes the consumer's anchor (lock 8, kind `consumer`): a selection tries it and never waits, an operator command waits; `memory/consumers.rs` is the reference implementation |
| `src/lineage.rs` | Lineage reservations over the same `Session`: `reserve_lineage` resumes the one open `lineage_batch` or reserves the next offered event identities under the lock `rustflow/lineage-emit`; `acknowledge_lineage` pins the batch's manifest once |
| `src/lineage_import.rs` | OpenLineage import over the same `Session` (CAP-05): `acknowledge` records an object's raw occurrences and new progress (bytes consumed and their digest) in one transaction under the lock `rustflow/lineage-import`, only if the stored progress is the one the importer read; `pending_projection` and `record_projection` project each raw occurrence once; `imports`, `progress` and `occurrences` read them back |

Readers (catalog export, history, OpenLineage, inspect) do not go through `Store`: a
backend also implements `read::Sessions`, a plain SQL session that executes the
statements `read.rs` renders once per dialect from the same table description. A
backend adds no read queries of its own.

Implementations: `memory::MemoryStore` here, `flow_store::v2::SqliteStore` and
`flow_store_postgres::v2::PostgresStore` (one deployment per PostgreSQL schema, over any
connected `postgres::Client`: Unix socket, TCP or TLS is the caller's choice; it does not
depend on `flow-store`).

## What a backend must guarantee

1. **Atomicity.** Everything applied in a transaction commits together or not at all.
   Dropping a `Tx` rolls back. A failed `apply` poisons the transaction.
2. **Read your writes.** A load observes mutations already applied in the same
   transaction. `claim` relies on it when it settles one candidate and loads the next.
3. **Checked writes.** An insert of an existing key and an update whose expectation does
   not match exactly one row fail with `StoreError::Conflict`. The engine only writes what
   it derived from rows loaded under lock, so `Conflict` means a broken lock order or a
   defect. It must never be swallowed or retried.
4. **No clock in queries.** `now_ms` is read once per transaction and returned in the
   contexts. No load filters or orders by the backend clock; the engine compares times.
   This is what lets `testkit::Controlled` move time on a real database. PostgreSQL
   returns database time; SQLite returns host time (same host by definition).
5. **`commit` tells the truth.** `Committed` only when the commit is known durable.
   `Unknown` when it cannot tell (a connection lost during COMMIT, a failed fsync). The
   caller then resolves by identity (`load_attempt_by_commit`), never by assuming rollback.
6. **Transient failures are whole-command.** A lock timeout, deadlock or serialization
   failure is `StoreError::Transient` and leaves nothing written. The caller may run the
   command again from `begin`; a backend may also retry internally only if it restarts the
   transaction, because the decision must be made again from fresh rows.
7. **Format.** Every load that returns the deployment row fails with
   `StoreError::Format { found }` unless `deployment.format` is `schema::FORMAT` (235; format 235 adds the predecessor
   counts and `edge.seen`). A
   backend's `open` also checks its physical marker (SQLite `application_id` and
   `user_version`; for PostgreSQL the schema and the deployment row) and changes nothing
   in a database it refuses. There is no reader or converter for any other format.

## Lock order

SQLite takes the writer lock at `BEGIN IMMEDIATE`, which is the whole order. PostgreSQL
runs at READ COMMITTED and takes row locks, always in this order, never upgrading:

| # | Row | Mode |
| --- | --- | --- |
| 1 | `deployment` singleton | share; exclusive through `Tx::lock_deployment`, which the engine uses before `SetDeployment` |
| 2 | `run` | share; exclusive in `load_submit_context` and `load_run_page`, and in `load_claim_context` when the run has `max_running` (the budget counts rows of that run). A run that does not exist yet cannot be row-locked: `load_submit_context` first takes a transaction-scoped lock on the run key, so two first submissions of one key serialise instead of meeting at the insert |
| 3 | `worker` (claim only) | share |
| 4 | the command's own `invocation` | exclusive |
| 5 | its `attempt` | exclusive |
| 6 | dependants: `waiting` direct successors, ascending by task | exclusive |
| 7 | `propagation` row | exclusive |
| 8 | scope anchors: one per `(kind, name)` of the keys given to `load_scopes`, ascending | exclusive, held to the end of the transaction. A consumer's anchor (kind `consumer`, `Tx::lock_consumer`) sits at the same position: a claim's selection only tries it (`scope_busy` when taken), an operator command waits for it, and a completion takes none |
| 9 | the `order_unit` rows a transaction writes, ascending by `(stream, position)` (`lock_order_unit` before replacing facts), then their `order_stream` rows | exclusive; no other ordering load locks, and a claim only reads `load_gate` |
| 10 | `partition_domain` rows, ascending by name (`load_partition_domain` under `Intent::Write`) | exclusive, taken after every lock above and only by a definition or membership change; readers take no lock, because a membership change writes its members and the raised revision in one commit |
| 11 | `named_limit` rows, ascending by name | exclusive and last. A claim takes them in `load_limit_slots` and never waits (`FOR UPDATE SKIP LOCKED`; a row that does not come back is reported as `contended`), because it holds its invocation lock; the engine then commits or admits without taking another lock. A `LimitMutation::Wake` waits for the row (`FOR UPDATE`) as the last write of a transaction that freed a slot, then locks the waiters' invocations it makes claimable with `SKIP LOCKED`. A parking claim holds the row until its `limit_waiter` row is committed, so a wake cannot miss it. A project apply writes the rows under the exclusive deployment lock |

A maintenance command takes its own short order: the `deployment` row (exclusive in
`complete_maintenance`, through `lock_deployment`; share in a claim or renewal), then every
`maintenance_job` row (`load_maintenance` under `Intent::Write`, `FOR UPDATE`, in
`(kind, scope)` order), then the `worker` rows its step deletes. It never locks an
invocation or attempt. The exclusive deployment lock orders a `workers.reap` step against
every claim (which holds the deployment share lock while it reads the worker and inserts
the attempt that would protect it) and every domain assignment (which also locks the
deployment exclusively), so the guard below never meets a reference that a concurrent
transaction is about to commit.

An automation command takes the `deployment` row (share), then one
`automation` row (`load_automation` or `load_due_automations` under `Intent::Write`,
`FOR UPDATE`; discovery by `load_due_automations` uses `FOR UPDATE SKIP LOCKED`, so a
second evaluator passes over a row the first holds), then that automation's
`automation_request` rows in key order (`load_open_requests`, `load_request`, `FOR
UPDATE`). It never locks an invocation or attempt. The one transaction that takes both is
a sensor's completion: its invocation (4) and attempt (5), then its automation row and
requests; likewise a transaction that ends a backfill member run (a completion,
propagation, cancellation, expiry, resolution or claim settle) takes its locks 1 to 9,
then the backfill's automation row (before 10 and 11) to make the campaign due. No
automation transaction takes 4 or 5, so the order cannot invert. Pending
requests are found without a lock (`load_pending_requests`); a dispatch marks a request
with an `UpdateRequest` that expects it still `pending`, and the run key lock of
`load_submit_context` (2) orders two dispatches of one request. Run removal never
touches these tables (the `exported_evaluation` watermark included): a request outlives its run (its tombstone answers for it), and the
retention facts report a run that an automation names as its latest evaluator run.

A claim or renewal may also update its own `worker` row (`TouchWorker`, at most once per
resolution of the idle age): on PostgreSQL that is the one place a share lock (3) becomes
exclusive. Only one transaction of a worker incarnation is open at a time (the worker's
coordinator thread issues every command), so the upgrade cannot wait on another holder of
the same row's share lock except a read-only inspection, which never upgrades.

Rules that make this order safe:

- **Lock dependants before reading their predecessors.** In `load_completion_context`,
  `load_propagation` and `load_waiting`, first lock the `waiting` dependants (one
  statement), then read their predecessors' states (a later statement, so it sees every
  commit that preceded the lock). Two completions of two predecessors of the same
  dependant then serialise on the dependant, and the second sees the first's outcome.
  Reading states in the same statement that takes the lock loses that update: both
  completions would see the other predecessor still running and the dependant would never
  become ready. The engine overlays the state its own transaction is about to write;
  everything else must come from committed rows read after the lock.
- **Only `waiting` dependants are locked.** A `waiting` invocation cannot be the target of
  a claim or a completion, so step 6 never waits on a transaction that is itself waiting
  at step 4 for one of our rows. Predecessor rows are read, never locked.
- **Terminal states are immutable**, so an unlocked read of a predecessor that shows a
  terminal state is final. A stale non-terminal read can only make a dependant wait, and
  `reconcile` repairs any lost update from the authoritative rows.
- **Candidate discovery** (`load_claim_context` without `only`) returns only due
  candidates (`not_before_ms` at most `ClaimSelector::due_by_ms`, else the transaction's
  own time) and may use `FOR UPDATE SKIP LOCKED` on the invocation; after the lock the
  returned row must be the re-read row. It never locks a candidate that is not due: a
  parked limit waiter it held would be skipped by a concurrent wake (which also uses
  `SKIP LOCKED`) and wait for its recheck with the slot free. Take locks 2 and 3 for that candidate before returning. If the run row is
  needed exclusively (budget) and the invocation was locked first by `SKIP LOCKED`, the
  order 4-before-2 is safe only because discovery skips rather than waits; a targeted
  load (`only`) must take the run lock first.
- **The propagation row comes last.** `load_propagation` finds the row without locking
  it, locks the dependants it names (6), then locks the row (7). If another transaction
  moved its cursor or deleted it meanwhile, that transaction evaluated those successors:
  the page is `moved` (no dependants, nothing to write) and the engine's step reads again.
  Two propagation steps of one row (a worker's control step beside `rflow recovery
  resolve`) therefore both succeed; neither is answered `Transient`.
- **Scope anchors come after everything else and a claim never waits for one.**
  `load_scopes(keys, wait = false)` tries each anchor and returns `contended` instead of
  waiting, because a claim already holds its invocation lock. `wait = true` (resolution)
  waits, in key order. The anchor must exist before the first row of that name does:
  PostgreSQL uses a transaction-level advisory lock on the schema, kind and name, never an
  insert, which would wait for a concurrent first use. After the lock, the generation,
  reservations and once admissions are read in later statements, so they include every
  commit that held the anchor before.
- Deadlocks that remain possible (for example two run-wide cancellations) surface as
  `Transient`.

## Loads

The method documentation in `src/tx.rs` is normative. Points that are easy to get wrong:

- `load_claim_context` without `only` returns the first invocation in
  `(not_before_ms, run, task)` order after the cursor that is `ready`, `retry_wait` or `deferred`, in
  a served queue (empty list: every queue) and in a sealed run. It does **not** test
  `not_before_ms` against the clock. With `only` it returns that invocation in any state;
  `explain` uses this under `Intent::Read`.
- `load_completion_context` with `commit = None` is the renewal load: `prior` is `None`,
  `dependents` is `Loaded(vec![])`. With a commit, `prior` is the attempt that already
  carries that commit id on **any** invocation, and `dependents` is `Deferred` when the
  task has more than `fanout` direct successors in any state (then none is loaded or
  locked), else the `waiting` ones. Each dependent carries its `PredecessorCounts` and
  only its first edge from the completing task (kind, `seen` and the predecessor's
  state) and any edge whose `seen` is `pending`, so a completion reads one edge per
  waiting successor however wide it is.
- `load_propagation` examines up to `limit` successors after the row's cursor, returns the
  `waiting` ones among them, each with its counts, its one edge from the row's task
  and its `pending` edges, and sets `next` to the last examined successor only when more remain.
- `load_waiting` (reconcile) returns each waiting invocation with its counts and every
  first edge, so the engine can recount it.
- `Mutation::CountPredecessors` replaces an invocation's counts and the `seen` of the
  edges it names, only if the stored counts are `expect` (else a conflict). It is
  written only under that invocation's own row lock (lock 4 or 6).
- `load_expiring` returns running attempts by lease end whether or not they have expired.
- `load_maintenance` returns every `maintenance_job` row in `(kind, scope)` order, locked
  `FOR UPDATE` under `Intent::Write`. `load_unreferenced_workers(after, limit)` pages the
  `worker` rows that no `attempt` names and that own no `domain`, in incarnation order
  after the cursor, without locks; the engine decides which of them are drained or idle.
  `TouchWorker` raises `last_seen_at_ms` and changes nothing when the row is missing or
  already newer. `DeleteWorker` expects its row; a referenced one is refused by the guard
  as `Conflict`.
- `load_project` returns the greatest `project_revision` (with an empty `document`),
  every `flow` by name and every `resource` by `(kind, name)`; `load_project_revision`
  finds one by `plan_digest` with its document; `load_flow` and `load_resource` read one
  row. They take no locks: `rflow project apply` takes lock 1 exclusively, so a reader under
  the deployment lock sees one applied state. `load_unfinished_runs(flow)` counts the
  flow's runs that are unsealed or have an invocation in a non-terminal state, without
  locks (a plan warning, never a decision). `InsertProjectRevision` fails on an existing
  generation or plan digest; `PutFlow` and `PutResource` insert when
  `expect_generation` is `None`, else replace every mutable column expecting the stored
  `changed_generation`.
- Retention loads take no locks and run their SQL once, over `read::Session`
  (`src/retention.rs`). `load_retention_facts(after, only, limit)` pages runs that have no
  tombstone with the facts the guards and rules need: flow, revision, created and
  finished times, cancel intent, invocation counts per state, open holds, active
  reservations, retained linked children or binders, unexported events, whether the
  run's terminal lineage event is in an acknowledged batch, and the pin.
  `load_newest_terminal(flow, revision, limit)` returns the newest sealed all-terminal
  untombstoned runs of one group; `load_run_extent(run)` counts the rows of each
  `RunTable`; `load_tombstone`, `load_tombstones` and `load_pin` read those rows.
- Value and sweep loads take no locks and run their SQL once (`src/values.rs`):
  `load_run_values(run)` the accepted outputs of one run with their task's
  epoch, acceptance time and write scopes, whether the output is its slice's current
  record, and `consumed`: whether a `bound` `asset_input` row of an untombstoned run that
  is unsealed or has a non-terminal invocation names it; `load_condemned(store, after, limit)` and
  `load_condemned_object(store, digest)` the sweep rows; `load_referenced(store,
  digests)` the digests an unexpired output or a checkpoint names;
  `load_plan_candidates(after, limit)` the plan revisions no run or flow names and
  a tombstone does, with the newest such run's finish; `load_flow_revisions(flow,
  limit)` a flow's newest revisions. `ExpireOutput`, `RestoreOutput`,
  `PutCondemned`, `DeleteCondemned` and `DeletePlan` write them.
  `DeleteRunRows{run, table, limit}` deletes at most `limit` rows of one table in key
  order; the schema guard refuses it without an expiring tombstone. `SetTombstoneRemoved`
  expects an expiring row.
- `load_plan(revision)` returns the stored plan document and `load_run_summary(run)` the
  run row with the number of invocations per state (ascending by state, positive counts
  only). Both take no locks and may be called with either intent.

- `load_scopes` returns the active (`reserved`, `held`) reservations and every once
  admission overlapping any given key, each row once, and the generation of each
  `(kind, name)` (0 when none is stored). Under `Intent::Read` it locks nothing.
  `load_claim_context` leaves `ClaimContext.scopes` empty.

- `load_checkpoint(run, task, epoch)` returns one `checkpoint` row with its bytes: the
  row of that epoch, or with `None` the row of the greatest epoch. It takes no locks; the
  engine calls it after the invocation row of its transaction is locked.
  `load_claim_context` leaves `ClaimContext.checkpoint` empty. `InsertCheckpoint` is
  applied with the attempt and invocation updates of the same deferral.

- `load_inputs(commits)` returns the `output` rows of those commits without their value
  bytes, ordered by `(commit, slot)`, and every `input_unavailable` row of those commits,
  whatever its state. It takes no locks. `load_claim_context` leaves
  `ClaimContext.inputs` and `ClaimContext.asset_inputs` empty; the engine fills the
  latter from `load_asset_inputs` and `load_slice_records` (`AssetInputContext`:
  `pinned`, one `AssetPort {parameter, asset, missing, rows}` per input port, time
  windows by slice). `load_unavailable(after, limit)` pages the `open` records
  in `(commit, slot)` order. `PutInputUnavailable` inserts or replaces the row of its key;
  it is applied after the invocation and attempt rows of its transaction, so it adds no
  lock ahead of the order above.
- `load_hold(run, task, epoch)` returns the hold with every reservation of that dispatch
  in any state and every resolution of the hold; `load_holds` pages open holds in
  `(run, task, epoch)` order.
- `SetReservations` is blind: it sets every not-yet-released reservation of one dispatch
  and succeeds when there is none.

A networked backend should issue each load as one pipelined exchange; the engine makes at
most a bounded number of loads per command transaction (a claim page: up to
`Limits::claim_scan` examined plus `Limits::eligibility_scan` passed, normally one; every
other command: one or two).

## Schema

`schema::TABLES` is the single description: tables, columns, keys, vocabularies, the
immutable-column annotation, deletability and the indexes. `render_sqlite()` and
`render_postgres(schema_name)` are the only DDL. A backend adds no table, column or
constraint of its own; change the description and both renderings follow. Generated
guards reject updates of immutable columns. Deletion is per table (`schema::Deletion`):
`propagation` is `Always` deletable; `worker` is `Unreferenced`, so its guard
(`worker_no_delete`, a `BEFORE DELETE` trigger on both dialects) refuses a row while an
`attempt.worker_incarnation` or a `domain.owner` names it; `plan` likewise while a `run`,
a `flow` or a backfill's `automation.pinned_revision` names it. The automation tables
are `Unreferenced` too, with references that may match several columns
(`Reference::also`) and count only referencing rows in some states
(`Reference::where_in`): an `automation` is kept while it is `active` or `paused` (it
names itself) and while any request, evaluation or member of it is left; a request while
it is `pending` or its run exists; an evaluation while it is the latest of a live
automation; a member while its automation is live. Every other table refuses every
delete except the per-run tables, which are `OfExpiringRun`: their guard
(`<table>_no_delete`; on PostgreSQL the function `t_delete_guard()`) refuses a row unless
the `run_tombstone` of its run is `expiring`. `output` and `input_unavailable` find their
run through `attempt.commit_id`. Only `retention.runs` writes an expiring tombstone, so
no other path can remove part of a run. The PostgreSQL guard is a row trigger: it runs after the row is locked and its
queries read a fresh READ COMMITTED snapshot.

| Table | Key | Notes |
| --- | --- | --- |
| `deployment`, `deployment_incarnation` | singleton / incarnation | namespace, current incarnation, active flag, format marker, `limits` (set by the first `named_limit` insert and never cleared: a claim reads no limit row while it is unset); incarnation history |
| `plan` | `revision` | plan document bytes, stored once |
| `run` | `run` | revision, parameters digest, deadline, `max_running`, task count (`tasks`: the declared tasks, raised by each expansion's children, format 231), `sealed`, cancel intent, the registered `flow` it was submitted as (`NULL` for a plan submitted directly; immutable, partial index `(flow, run)`), the creation time (index `run_created (created_at_ms, run)` for the newest-first run list, and partial index `run_flow_created (flow, created_at_ms, run)` for one flow's), and its `context` (why it started, canonical JSON, immutable, `NULL` without one) |
| `invocation` | `(run, task)` | predecessor counts (format 235: `predecessors_open`, `_succeeded`, `_failed`, `_skipped` over counted first edges, `predecessors_ordering` over asset edges whose producer is not terminal; zero at insert), state, epoch, `retries_used`, `not_before_ms`, deadline, timeout, pinned digests, `output_slots`, `checkpoint` contract, loss policy, queue, trigger rule, retry policy, failure, cancel flag, `assets` (the task's asset declarations: slot per asset and checks, `{}` when none) |
| `edge` | `(run, task, predecessor)` | kind (`data`, `control`, or `expansion`: a join's wait for the children its predecessor names), slot, parameter, optional, `seen` (format 235: the outcome the edge is counted as in its task's counts, `open`, `succeeded`, `failed` or `skipped`, or `pending` for an edge an expansion's sealing inserted, not yet counted; partial index `edge_pending (run, task, predecessor)` where `pending`) |
| `expansion` | `(run, producer)` | one sealed expansion (format 231): the template, the accepting commit, the canonical JSON map of key to child task, the child count and the seal time; inserted once by `InsertExpansion` in the transaction that accepts the producer's success, with the children's invocations and edges; immutable; deleted with its run |
| `attempt` | `id`; unique `(run, task, epoch)`; unique `commit_id` | worker and deployment incarnation, state, lease, timing, commit id, status, outcome digest, failure class, report |
| `acceptance` | `commit_id`; unique `(run, task)` | the one outcome dependants bind to |
| `output` | `(commit_id, slot)` | codec contract, size, digest and `representation`: `inline` with the value bytes, or `external` with the identity of the artifact `store` and no bytes; `expired_at_ms` once value retention let the value go (an expired inline output has no bytes; `RestoreOutput` puts them back). Indexed on `(store, digest)` for the orphan sweep |
| `checkpoint` | `(run, task, epoch)`; unique `commit_id` | the checkpoint a deferred attempt committed: codec contract, size, digest, `representation` as for `output`, delay, wake time and commit time. Immutable, never deleted |
| `materialization` | `(commit_id, asset, partition_key)`; `(asset, partition_key, accepted_at_ms, commit_id)`; `materialization_feed (asset, accepted_at_ms, commit_id, partition_key)`, `materialization_order (asset, order_key, partition_key)` | one asset materialization of an accepted success, inserted with the acceptance: run, task, epoch, attempt, the slot holding the value, its size and content digest (kept so the history outlives value retention), acceptance time; `coverage` `value` or `empty` (accepted evidence that the slice is empty: slot `''`, size 0) and the slice's `order_key` in its domain (0 for the whole asset). Immutable; deleted with its run |
| `observed_schema` | `digest` | one observed schema (G-05): format `arrow/1` or `npy/1` and its canonical body, or `reported/1`, the `[[name, type], ...]` schema a capturing task reports for its source (format 224), (field names, types and nullability, or dtype), inserted with the first acceptance that observed it; an equal body is inserted once, a different body under the same digest is refused. Never deleted |
| `output_schema` | `(commit_id, slot)`; `(run, task)`, `(schema_digest)` | the observed schema of one accepted output: run, task, schema digest, row count (Arrow) or shape (npy), inserted with the acceptance. Immutable; deleted with its run |
| `check_result` | `(commit_id, check_name, partition_key)` (one verdict per slice) | one verdict (`pass`, `fail`, `error`, `not_run`) of a declared check over a materialization of the same commit, with its asset, severity (`error` or `warn`) and time. Immutable; deleted with its run |
| `input_unavailable` | `(commit_id, slot)` | an output whose bytes a worker found missing or corrupt, or that value retention expired: state `open` or `cleared`, fault (`missing`, `corrupt` or `expired`), the reporting run, task and epoch, report count and times, and for `expired` exactly the `policy_generation` |
| `artifact_condemned` | `(store, digest)` | the orphan sweep's decision about one object: size, state `condemned`, `deleting` or `deleted`, condemned and changed times. A completion naming a row's object is refused until the row is removed (`DeleteCondemned`) |
| `worker` | `incarnation` | registrations: logical id, host, capability revision, drain request, `last_seen_at_ms` (raised by claims, renewals and the worker loop's heartbeat), `named` (the worker named its logical slot) and `exited_at_ms` (format 222: it stopped admitting for good; partial index `worker_open_slot` on `logical_id` while absent). Deleted only by `workers.reap`, and only while unreferenced |
| `project_revision` | `generation`; unique `plan_digest` | one applied project plan: project, desired digest, the plan document without its bodies, actor, source ref, applied time. Append-only; the greatest generation is current |
| `flow` | `name` | a registered flow: the plan revision new runs use, state `active` or `retired`, owner (`project:<name>` or `direct`), digest and document of its effective values, the project generation that changed it |
| `resource` | `(kind, name)` | a desired-state resource of kind `route_policy`, `worker_profile`, `generation`, `retention_policy` or `maintenance`: digest and document of its values, owner, changing generation. The routing policy also keeps its own `route_policy` generations |
| `run_tombstone` | `run` | what a removed run leaves: revision, flow, created and finished times, outcome, task count, the rule and policy generation that expired it, state `expiring` or `removed`, decided and removed times, and an `archive_batch` for the history export (PC-07). Never deleted; `removed_at_ms` is set once |
| `retention_pin` | `(kind, name)` | an operator pin; kind `run` (`rflow retention pin`): reason and time; deleted by `unpin` |
| `maintenance_job` | `(kind, scope)` | one row per maintenance kind on scope `deployment` (`artifacts.sweep`, `catalog.export`, `contracts.generate`, `history.compact`, `history.export`, `lineage.emit`, `lineage.import`, `retention.automation`, `retention.runs`, `retention.values`, `workers.reap`), seeded at init; a kind whose `MaintenanceKind::implemented` is false is never due or claimed: state `idle` or `leased`, epoch, owner incarnation and lease end (set exactly when leased), next due time, page cursor, last success, items of the last step and in total, last error |
| `event_outbox` | `seq`; unique `(run, task, epoch, kind)` | one row per transition |
| `lineage_batch` | `batch`; open index where no manifest | a reserved lineage emission batch: incarnation, reservation time and, once acknowledged, the manifest's SHA-256 and size (both or neither); never deleted |
| `lineage_event` | `event`; `(batch, event)`, `(run, last)` | one reserved OpenLineage event identity: its run (`NULL` for a static event), whether it is the run's terminal event, its batch; deleted with its run |
| `lineage_import` | `(import, object)` | the progress of one object of one applied `lineage.imports` entry: the location it was read at (an import reads one), bytes consumed through the last complete record, their SHA-256, records acknowledged, creation and change times; never deleted |
| `lineage_occurrence` | `(import, object, position)`; unique `ordinal`, `(import, ordinal)`, raw index on `ordinal` where `raw` | one imported record where it was read: its length, arrival ordinal, SHA-256 and exact bytes (`NULL` only for a record over 1 MiB), kind (`run`, `job`, `dataset` or `invalid` with its reason), event type, time, producer and run id, and state `raw` until its projection (the pinned envelope's summary, `NULL` for an invalid record) is recorded; never task state, never deleted |
| `history_run_batch` | `batch`; open index where no manifest | a reserved history run-manifest batch: incarnation, reservation time and, once acknowledged, the file's SHA-256 and size (both or neither); never deleted, so a removed run's tombstone (`archive_batch`) still finds it |
| `history_run` | `run`; `(batch, run)` | one finished run whose manifest a history batch holds, with the manifest's digest; deleted with its run |
| `history_pack` | `generation` | one compaction generation (format 221): the SHA-256 and size of one pack's layout and Parquet file, incarnation and publication time; generation G of the outcome dataset is every pack up to G; never deleted |
| `history_pack_member` | `batch`; `(generation, batch)` | one acknowledged outcome batch a pack holds; a batch is packed once; never deleted |
| `version_key` | `singleton` (= 1) | the deployment's secret version key, 32 random bytes as 64 hexadecimal digits made at init; copied by a restore; read only as `read::VersionKey`, whose `id` and `outcome` give the keyed IDs exports publish; never deleted |
| `propagation` | `(run, task)` | rebuildable hint: dependants of this task need evaluation |
| `scope_generation` | `(kind, name)` | the last generation handed out for that name |
| `reservation` | `(run, task, epoch, kind, name, slice)` | generation, state `reserved`, `held` or `released` |
| `once_admission` | `(name, slice)` | owning run, task and epoch, state `admitted`, `completed` or `void`, `repeat_authorised`, admission time |
| `hold` | `(run, task, epoch)` | reason, the accepted failure's commit id if any, opened time, state `open` or `closed` |
| `resolution` | `(run, task, epoch, action)` | actor, explanation, evidence digest, commit id, the scopes it released, record digest, time; never updated |
| `automation` | `name`; `automation_due (due_at_ms, name)` where due, `(flow, name)`, `(evaluation_run)` where present | A schedule, sensor, condition or backfill (`kind`; `recovery` is checked and reserved for AU-11's recovery evaluators), its target `flow` (`NULL` only for a sensor), state `active`, `paused`, `retired`, `completed` or `cancelled`, digest and document of its definition, owner and changing generation, a backfill's `pinned_revision` (present exactly for a backfill), cursor and its revision, evaluation number and a sensor's latest `evaluation_run`, due, paused and last evaluated times, `last_result`. Name, kind, flow and pinned revision are immutable |
| `automation_request` | `(automation, key)`; `request_pending (not_before_ms, created_at_ms, automation, key)` where `pending`; unique `request_run (run)` where present; `request_open (automation, state)` where no outcome | one request of an automation: flow, run context and its digest, producing evaluation, backfill member ordinal, creation time; state `pending`, `dispatched` (exactly when `run` is present, with its revision and dispatch time) or `skipped` (with a reason; `hold_closed` is reserved for AU-11; a refused partition selection records its code in lower case, `RequestReason::SELECTION_REFUSALS`), `not_before_ms`, and the run's outcome and finish time once recorded. Outlives its run |
| `automation_evaluation` | `(automation, evaluation)` | one evaluation that decided something: time, result (`resolved`, `no_action` and `resolution_refused` are reserved for AU-11), cursor revision before and after, request count, the cut it read, its bounded explanation and a sensor's evaluator run. Immutable |
| `automation_member` | `(automation, ordinal)`; unique `(automation, key)` | one key of a backfill's listed membership. Immutable |
| `partition_domain` | `name` | A partition domain, kind `static`, `dynamic`, `time` or `multi` (immutable), state `active` or `retired`, current `revision` (raised by every definition or membership change), digest and document of its definition, owner and changing generation. Never deleted |
| `partition_domain_revision` | `(domain, revision)` | one definition of a domain: digest, document, creation time. Immutable, never deleted |
| `partition_member` | `(domain, key, added_revision)`; unique `partition_member_live (domain, key)` where not retired; `(domain, ordinal)` | one membership of a key: ordinal, source, added time, and once retired the retiring revision and time (both or neither, after the addition) and the operator's `retired_reason` (1 to 1024 characters, only on a retired row). A reintroduced key is a new row that keeps its first ordinal; a new key takes the next one (`load_partition_max_ordinal`, the highest ordinal of any row, read under lock 10). Never deleted |
| `asset_partition` | `asset`; `(domain, asset)` | an asset's binding to one domain (immutable) with the digest and document of its extent, owner and changing generation. Never deleted |
| `run_partition` | `(run, domain)`; `(domain, run)` | one row per domain the run's plan uses, pinned at submission: domain revision, canonical selection (`null` when the run selects nothing in it, count 0), key count. Immutable; deleted with its run |
| `asset_input` | `(run, task, parameter, partition_key)`; `asset_input_source (asset, partition_key, commit_id)`, `(source_run)` where present | one input slice of an invocation pinned at its first admission: state `bound` (commit, slot and source run), `empty` (commit and source run), `missing` or `out_of_range`, epoch and time. Immutable; deleted with its run |
| `history_evaluation_batch` | `batch`; open index where no manifest; `(automation, last_evaluation)` | a reserved history export batch of evaluations `(first_evaluation, last_evaluation]` of one automation: incarnation, reservation time and, once acknowledged, the manifest's SHA-256 and size (both or neither). Never deleted. `automation.exported_evaluation` is the watermark (at most `evaluation`), read by `load_evaluation_export` (by `retention.automation` only while a history destination is applied) and moved by `SetExportedEvaluation` when `history::acknowledge_evaluations` pins a batch |
| `source` | `name` | one source (CAP-01): `revision` (accepted polls and resets), `cursor` (at most 3072 bytes, `NULL` before the first poll or after `--clear`), the flow and task of the newest accepted poll, the newest reported schema digest, times. Written only under its `source` scope anchor (lock 8). Never deleted |
| `source_poll` | `(source, revision)`; `source_poll_commit (commit_id)` | one accepted poll (`batch` or `empty`: commit, run, task, epoch) or operator `reset` (actor, reason), with the cursor after it, its `range_doc` and `gap` documents (2 to 4096 bytes), the reported schema digest, `schema_changed` and the number of landed versions (the commit's `materialization` rows, not copied). Never updated; never deleted (no retention trim yet) |
| `order_stream` | `stream` | A named chain of units: its `start` boundary (`NULL` admits nothing), revision, times. Never deleted |
| `order_unit` | `(stream, position)` | one position: label, revision, the sorted facts (`["checked","materialized",…]`) and `grouped` flag of the latest accepted success owning it, with its commit, run, task and acceptance time (all or none). Inserted without facts; updated at its revision. Never deleted |
| `order_mark` | `(stream, position, action, record_digest)` | one operator mark: `start` (position `''`, with its `value`) or `pass` of one unit, actor, explanation, time. Never deleted |
| `order_member` | `(run, task, stream, position)`; `order_occupant (stream, position, run, task)` | one unit an invocation occupies, resolved at submission. Immutable; deleted with its run |
| `order_decision` | `(run, task, epoch, kind)` | guard 9's retained decision for one dispatch: `admitted`, `failed` or `skipped`, the bounded gate evidence (2 to 4096 bytes), cut and decision times. Immutable; deleted with its run |
| `named_limit` | `name` | one named limit: `state` (`active` or `retired`; a retired limit bounds nothing), `slots` (`NULL` bounds nothing), the rate (`rate_count` units each `rate_period_ms`, both `NULL` for none; `burst`, `jitter_pct`), `next_unit_ms` (the one stored time of the rate: when its next unit is admitted; `NULL` until the first is spent), the pause, an operator's or the one a member's `throttled` failure sets until its wake (`paused_until_ms`, the largest integer for no end, and the `pause` record; both `NULL` when not paused), `members` (canonical JSON `{"groups":[...],"tasks":[...]}`), `on_throttle` (the canonical JSON retry policy a member's `throttled` failure waits by), revision and change time. An apply writes the definition and keeps `next_unit_ms` and the pause. `LimitMutation::Pace` moves `next_unit_ms` of a limit with `slots` 1 and a rate forward, never back, to `(2 * burst - 1)` intervals (plus the jitter share) after the last unit its one holder spent itself, so the next unit is due `burst` intervals after that one; it reads nothing and is ignored for any other limit. The row is lock 11. Never deleted |
| `limit_reservation` | `(limit_name, run, task, epoch)`; `limit_reservation_active (limit_name, reserved_at_ms)` where `reserved` or `held`; `(run, task)` | one slot of a limit taken by one dispatch, with the write-scope reservation states: `reserved` while it runs or is deferred, `held` with its recovery hold, `released`. Deleted with its run |
| `limit_throttle` | `(run, task, epoch)` | one accepted `throttled` failure of a dispatch that held a limit and waits to run again: the commit, the `retry_after_ms` the task gave (`NULL` for none), the wake and the acceptance time. A task's rows are its `throttles_used`, counted apart from the invocation's `retries_used`; the row keeps the wake a replay of the commit returns. Immutable; deleted with its run |
| `limit_waiter` | `(limit_name, run, task)`; `limit_waiter_order (limit_name, parked_at_ms, run, task)`; `(run, task)` | a claimable invocation parked because the limit had no free slot, no unit of its rate, or is paused: `parked_at_ms` is its place in the wake order and is kept when it is parked again, `woken_at_ms` is set by a wake and cleared by the next park. A hint that a claim rebuilds: deleted at the invocation's admission and with its run, and deletable at any time |
| `consumer` | `name` | one consumer port: `asset`, the owning `FLOW.TASK` and parameter, `generation` (from 1; raised only by `rflow consumers reprocess`), `sequence` (of its last selection), the policy as applied (`limit`, `versions`, `order`, `start_ms`, `allow_empty`), revision and times. Written by project apply and by a first selection; never deleted |
| `application` | `(consumer, generation, asset, partition_key, commit_id)`; partial indexes where `admitted` on `(run, task)` and on `(consumer, generation, admitted_at_ms)` | one version given to (or skipped for) one consumer generation: `state` (`admitted`, `confirmed`, `skipped`, `void`) and reason, slot and `accepted_at_ms`, the owning `(run, task, epoch)`, the operation identity and selection sequence, the confirming commit, receipt and changed-row count, times. Outlives its run: never deleted |

The invocation row also carries its declared `writes` (canonical JSON, `[]` when none),
`once` and its ordering `gate` (canonical JSON, `{}` when none), all
immutable.

Indexes that carry the hot paths: `invocation_claimable (not_before_ms, run, task) WHERE
state IN ('ready','retry_wait','deferred')`, `invocation_waiting`, `invocation_running`,
`attempt_lease`, `attempt_worker` (the worker delete guard), `edge_successor`. Write queries so the planner can use them (the SQLite
test asserts this with `EXPLAIN QUERY PLAN`).

Text columns render as `text COLLATE "C"` on PostgreSQL, so claim order, lock order and
cursor comparisons are byte order on every backend (SQLite `BINARY`, Rust `str`), never the
database locale.

Every attempt that ends through a completion records its commit id, status and outcome
digest, so `lookup(commit)` answers for a failure that scheduled a retry as well as for a
final outcome. `acceptance` holds only the final one.

## Proving an implementation

`flow_engine::conformance` (feature `conformance`) is the definition of parity. A backend
implements `conformance::Backend::connect` (open another handle on the case's deployment,
namespace `"deployment"`) and runs every case of `conformance::cases()` on a fresh
deployment each. The cases assert only on engine results, use `testkit::Controlled` for
time and faults, and keep a wide margin from every time boundary, so they run on a real
clock. See `crates/flow-engine/tests/memory_conformance.rs`,
`crates/flow-store/tests/v2_conformance.rs` and
`crates/flow-store-postgres/tests/v2_postgres.rs` (one schema per case).

Backend-specific tests belong beside the backend: the format marker, the rendered schema's
guards, index use, and real races between connections with explicit pause points. For
PostgreSQL that means claim/claim, claim/cancel, complete/expire, complete/complete-replay
and two completions of two predecessors of one dependant, plus a connection dropped during
COMMIT for the `Unknown` path. `tests/v2_postgres.rs` has each of them: the first command
pauses inside its commit with every lock held (`PostgresStore::pause_before_commit`), the
second is observed waiting on it in `pg_blocking_pids`, and the COMMIT cases go through a
fixture TCP relay that either withholds COMMIT or cuts the connection after the server's
reply. They are registered in `tools/native_postgres_cases.py` for the gate's
`native-postgres` phase.

PostgreSQL maps deadlock, serialization failure, lock timeout and statement cancellation to
`Transient`, integrity and guard violations to `Conflict`, and a COMMIT that gets no answer
(connection lost, closed or timed out) to `Unknown`; a COMMIT the server refuses is a
definite rollback. Each load and each mutation is one exchange (statements are prepared once
per connection, and a run of invocation and edge inserts is one statement per table). On
the reference fixture: claim 9, renew 7, complete with one successor 16, a 256-task submit
page 8 (`exchanges_and_latency_per_command_stay_within_the_claim_budget` asserts the claim
budget of 16 and that the store's count equals what crosses the wire).
