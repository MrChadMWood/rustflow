# Source capture, confirmed consumption and observation on the engine

This page is the design for moving three behaviours from the earlier
command route onto the execution engine before beta: **source capture** (a
task advances a source's progress and lands what it read), **confirmed
consumption** (a task applies landed versions to a destination and the
deployment records exactly which versions were applied) and **observation**
(schema history, and OpenLineage events read from storage). It is a design
only: nothing here is implemented yet. Work item `R32-M4-03` and part of
`R32-M5-01` are delivered by the port plan at the end.

Three kinds of progress stay separate throughout, as the release authority
requires ([initial-release.md](initial-release.md), "Portable microbatch
processing"): the **trigger cursor** (a schedule tick or a sensor's cursor;
exists on the engine), the **source checkpoint** (what has been read from the
source; new here) and **consumer progress** (which landed versions each
consumer has applied; new here).

## 1. What r3.2 promises

| Promise | Source | Cases |
| --- | --- | --- |
| A source checkpoint, the exact batch references or an explicit completed-empty result, the schema observation and the task's completion are accepted in one transaction. A stale loser cannot advance capture. | [PROTOCOLS](r3.2/PROTOCOLS.md) 4.1; [WORKFLOW-CASE-STUDY](r3.2/WORKFLOW-CASE-STUDY.md) 5; `R32-M4-03` exit 1 | W01, W08, P23, P24 |
| Success, "no change", materialization, logical change and consumption are different facts. An empty poll is a success that covers its window and creates no materialization. | WORKFLOW-CASE-STUDY 2; [REVISED-PLAN](r3.2/REVISED-PLAN.md) 6.4 | W01, W04, P23, P25 |
| A consumer selects a bounded set of accepted, unconsumed materialization identities at a recorded cut. Selection is by identity, never by a time watermark, so sparse partitions (P1 and P3 without P2), late versions and corrected versions are selected exactly. | PROTOCOLS 4.2; REVISED-PLAN 7.4, 8.3; WORKFLOW-CASE-STUDY 6; exit 2 | W05, W09, W12, W23 |
| A newer empty poll does not hide an older unconsumed batch. Landed versions that a consumer still needs are kept, or their expiry is reported as a gap. | WORKFLOW-CASE-STUDY 5 and 6; exit 3 | W04, P25 |
| Consumption is confirmed only after the destination applied (or deduplicated) the selection. A load that changes zero rows still confirms, without a new target materialization or data version. | PROTOCOLS 4.2; WORKFLOW-CASE-STUDY 6 "Destination commit and recovery"; exit 4 | W10, W11, P26, R32-F, P05 |
| Each consumer has its own progress; a target rebuild is a separate, explicit event. Consumer and application identities survive restart, re-entry and regrouping. | PROTOCOLS 4.2, 4.4, 4.5; REVISED-PLAN 8.4 | W14, W19, W20, W25, W26, P29 to P34 |
| Schema identity is evidence bound to the source, the batch and the reader separately; a schema change is not a data change and gives no DDL authority. | REVISED-PLAN 8.7; WORKFLOW-CASE-STUDY 4; exit 5 | W06, W07 |
| OpenLineage events are read from local or S3 storage; the raw event is kept, accepted progress is atomic or replay-safe, and an imported `COMPLETE` grants no completion or publication authority. | REVISED-PLAN 10 and "Ingestion contract"; `R32-M5-01` | R32-G, S20, S21, S23, P20, W17 |
| All of it is part of the ordinary installed lifecycle. Ordinary success needs no external receipt. | initial-release.md; exit 6 | R32-J |

## 2. What the earlier route implements

Read from the code at `965c9c38`. Forty-five acceptance cases have
`capture`, `observation` or `destination` in `current_binding.old_route`;
twelve of them are `PASS` (R32-F, S03, W01, W06, W07, W09, W10, W11, W12,
W14, W17, W26).

- **`rflow capture`** has 24 subcommands (`init`, `record`, `poll`,
  `task-poll`, `task-receipt`, `scheduled-*`, `append-inbox-*`, `ordered-*`,
  `run-linked`, `checkpoint`, `pending`, `fetch`, `repair-landing`,
  `freshness`; `runner.rs` dispatches `Some("capture")`). They work on a
  separate private capture workspace on the retired workspace store
  (`flow_store::native_task`), not on a deployment, a project or a flow.
- **Readers are fixed.** `python/rflow/capture.py` exports two markers
  (`orders_snapshot()`, `sealed_json_rows()`) that raise when called; a
  declaration is accepted only when its syntax tree equals one of two
  templates. The runbook states that arbitrary Python extraction functions
  are outside the route. The spec promises capture for ordinary task code.
- **Destinations are fixed.** Loading goes to a SQLite inbox or to a
  built-in PostgreSQL "orders" destination
  (`flow_store::destination_inbox::orders`, the `orders_merge_operator`
  example, `schedule_orders.rs`), configured by environment variables and
  owner-issued private JSON plans.
- **Pins are opaque.** The cursor, window and schema of
  `flow_model::native_task::EmptyCapture` and the accepted batch are SHA-256
  values supplied by the caller; the route records that they changed, not
  what the schema or the range is.
- **Limits.** A batch is at most 64 KiB (`inbox_capture::MAX_BATCH_BYTES`),
  a snapshot at most 4 KiB, a pending page at most 32 batches, one
  protected admission at most 256 applications
  (`flow_model::protected_admission::MAX_APPLICATIONS`).
- **The model is sound and is kept.** `Checkpoint{revision, cursor}` with a
  compare at acceptance; `CaptureSelectionRequest` (consumer, target, target
  incarnation, generation, policy, cut, limit); `ConsumptionScope`, whose
  application digest ignores the target incarnation so that only an
  authorised generation change permits a repeat; `ProtectedConsumptionIntent`
  and `ConsumptionConfirmation{applied, changed_rows, receipt_digest}`.
- **`rflow observation`** (`init`, `register`, `register-s3`, `catalog`,
  `step`, `inspect`, `lineage-snapshot`, `intent`) imports OpenLineage 2.0.2
  JSON or JSONL into a separate observation workspace, from one or two
  registered sources taken in turn, with a raw acknowledgement before
  projection. `python/rflow/observations.py` holds publisher helpers.

Divergence from the spec, in short: the semantics of sections 4.1 and 4.2
are implemented, but not for user code, not for user destinations, not on a
deployment (no workers, roles, schedules, sensors, partitions, retention or
history of the engine) and not in the wheel's ordinary lifecycle (exit 6).
The size of this route is about 78,000 lines in `crates/` (95 files matching
capture or inbox, 19 consumption, 42 observation, 12 fixed "orders" files),
17 installed journeys and 11 documentation pages.

## 3. Engine model

Terms follow [engine.md](engine.md) and
`crates/flow-engine/ARCHITECTURE.md`: commands, claim guards 1 to 12, write
scopes, once admissions, holds and the five resolution actions.

### 3.1 Sources

A **source** is a named piece of deployment state: a revision and a bounded
cursor. A task that captures from it is an ordinary task.

- Table `source`: `name` (at most 128 bytes), `revision` (starts at 0),
  `cursor` (opaque text, at most 3,072 bytes, the bound a sensor cursor
  has), the flow and task of the last accepted poll, the digest of the
  newest reported schema (`schema_digest`), and times.
- Table `source_poll`, key `(source, revision)`, never updated: the commit
  identity of the accepting attempt, its run, task and epoch, the cursor
  after the poll, a `range_doc` document (bounded JSON the task chose, for
  example a time window or offsets; at most 4 KiB; the column is not named
  `range`, a reserved word in PostgreSQL), `coverage`
  (`batch`, `empty` or `reset`), an optional `gap` document, the digest of
  the reported schema, `schema_changed` (whether it differs from the
  previous reported schema), the number of landed versions, the `actor`
  and `reason` of a reset (a reset has no commit), and the acceptance
  time. Index `source_poll_commit (commit_id)`. The landed versions of a
  poll are the `materialization` rows of the same commit; they are not
  copied.
- `Envelope.capture` (optional, digested only when present, like
  `evaluation` and `empty`): the next cursor, range, coverage, gap and
  reported schema. The expected revision is not in the envelope; it is the
  revision the claim delivered.
- **Claim.** A capturing task holds a derived write scope of a new scope
  kind `source` on the source name. Guard 10 therefore admits one poll of a
  source at a time across the deployment; a second run waits with the
  existing scope reason. The grant carries the source's revision and cursor.
- **Complete.** `Engine::complete` loads the scope anchors (lock 8, as it
  does today), compares the source revision with the delivered one, and in
  the same transaction as the attempt's acceptance, values,
  materializations, observed schemas and events inserts the poll row and
  advances the source (`CaptureMutation`). On a mismatch nothing is written
  and the rejection is `SOURCE_SUPERSEDED`; the worker reports the failure
  class `source_superseded` and the task's retry policy applies: an
  authored `retry` retries that class (it wrote nothing) beside
  `RetryTask` and throttling. With the
  scope held, a mismatch arises only from an operator reset or a stale
  fence.
- **Empty poll.** `coverage: empty` advances the revision (the cursor may
  move), writes the reserved evidence fact `covered` and writes no
  materialization and no `changed` fact unless its reported schema changed
  (W01, P23, W06). The task succeeds.
  Its plain return slot may be absent, so a successor that reads it fails
  `input_unavailable` as after any empty result; successors of a capturing
  task gate on it (`gate={"task": "extract", "is": "materialized",
  "otherwise": "skip"}`) or read the landed asset.
- **Gap.** When the source no longer holds data between the checkpoint and
  the oldest data it can give, the body returns a gap with the batch or the
  empty result. It is stored on the poll row and raised as a `source_gap`
  event; the cursor never moves over lost data silently.
- **Reported schema.** The schema the task reports for the source is stored
  once in `observed_schema` under a new format name `reported/1` and
  referenced by the poll row, also for an empty poll (W06). When its digest
  differs from the previous poll's, the fact `changed` is written with the
  subject "schema of source", distinct from the data-version `changed` of
  an asset. Nothing alters a destination's tables.
- **Reset.** `rflow sources reset NAME (--cursor C | --clear)
  --expect-revision N [--actor A] [--reason R]` writes a `reset` poll row
  attributed to the operator and advances the revision. A poll running
  across the reset holds the older revision, so its completion is
  `SOURCE_SUPERSEDED` and writes nothing.

### 3.2 Landed versions

A landed batch is an ordinary materialization of an asset the capturing
task declares: a `reported` output port over a dynamic partition domain
(sparse landing, `SLOT@KEY`), or successive versions of an unpartitioned
asset. No new table. A corrected or late batch for a partition that was
landed before is a new `(commit_id, asset, partition_key)` row (W12).

### 3.3 Consumers and applications

A **consumer** is a task parameter that reads the unconsumed versions of an
asset. An **application** binds one consumer to one landed version.

- Table `consumer`: `name` (default `FLOW.TASK.PARAMETER`, or
  `TASK.PARAMETER` in a run of no registered flow; an explicit `name=` may
  be given so that a rename keeps progress), `asset`, the owning
  `FLOW.TASK` and parameter, `generation` (starts at 1; changed only by
  `rflow consumers reprocess`), the per-consumer `sequence` of the last
  selection, the policy as applied, a revision and times. `project apply`
  writes the row of every consumer port of an applied flow, so its versions
  are kept from the apply on; the first admission writes it for a run of no
  registered flow. A consumer name belongs to one task and asset: a port of
  another task or asset under the same name is refused.
- Table `application`, key `(consumer, generation, asset, partition_key,
  commit_id)`: state `admitted`, `confirmed`, `skipped` or `void`, a
  reason (`failed`, `cancelled`, `skipped`, `upstream_failed`,
  `unconfirmed` for a `void` row; `operator` for a `skipped` one), the
  materialized slot and the version's `accepted_at_ms`; the owning run,
  task and epoch; the operation identity; the selection's sequence number;
  the confirming commit, receipt and changed-row count; times. Partial
  indexes on the `admitted` rows by owner `(run, task)` and by `(consumer,
  generation, admitted_at_ms)`. Rows are never deleted: they outlive their
  run's tombstone. The SQL lives in `flow-store-api/src/consumers.rs`
  (`application` is not a protection row: the `admitted` applications of a
  `once=True` consumer task are its once targets, section 3.3 "Lost
  acknowledgement").
- **Selection** happens once, at the first admission of the invocation, in
  guard 8 next to asset-input pinning: the versions of the asset with
  coverage `value` that have no application in the consumer's generation in
  state `admitted`, `confirmed` or `skipped`, in arrival order
  `(accepted_at_ms, commit_id, partition_key)`, at most the port's `limit`
  (default 32, at most 256). The cut is the claim transaction. The
  selection is written as `admitted` applications, which are the
  invocation's pins for the port (an `asset_input` row holds one version
  per slice, so a consumer's several versions of one partition are pinned
  there instead); the admission binds each version's value as an asset
  input of the port's parameter. Retries, re-entry after deferral and
  recovery read the same rows and receive the same versions and operation
  identity unchanged; a version landed in between is not added.
- **Operation identity.** SHA-256 over the deployment namespace, consumer,
  generation, selection sequence and the sorted selected identities. The
  body receives it with the batches (`Batches.operation_id`) and should
  write it to the destination in the destination's own transaction, so
  that a repeat can be recognised there.
- **Policies** (declared on the port, all optional): `versions`
  (`latest`, the default: only the newest version of a partition is
  pending; an older one is superseded, never selected and not kept for the
  consumer, and needs no row; `all`: every version of a partition in
  arrival order), `order` (`arrival`, the default: one invocation holds
  admitted versions at a time, so a selection is a prefix of the pending
  sequence and another candidate waits, `consumer_held`; `independent`:
  candidates take disjoint pending versions at once), and `start` (a UTC
  date or instant: versions accepted before it are never pending for this
  consumer; without it every retained version is pending, also for a new
  consumer of an existing asset).
- **Empty selection.** With nothing pending the task is settled `skipped`
  with reason `nothing_pending` without dispatch, unless the port sets
  `allow_empty`.
- **Complete.** Success moves the selection to `confirmed` in the
  completion transaction (`ConsumerMutation`) and, for an ordered task,
  adds the reserved fact `consumed` to its unit. The body may confirm a
  prefix (`batches.confirm(count)`); the rest becomes `void` (reason
  `unconfirmed`) and is pending again. It may return a receipt and a
  changed-row count. A no-op load confirms with `changed_rows=0`; a plain
  output returned as `UNCHANGED` is accepted with no value and no
  materialization row, so no `materialized` or `changed` fact (W11, P26).
- **Failure.** A final failure, a cancellation before dispatch, a skip or
  an upstream failure voids the applications (W09: the batches stay landed
  and pending). A retry wait, a deferral, a lease loss under `retry_safe`
  and a hold keep them with the invocation: cancelling a dispatched
  invocation holds it for recovery and its versions stay admitted to it.
  A task with `once=True` (each application a once target) is held for any
  lost or failed-after-start attempt instead of retried.
- **Lost acknowledgement** (W10, P05, R32-F). Without `once`, the attempt
  expires and the retry receives the same selection and operation identity;
  the body's lookup in the destination makes the repeat a no-op. With
  `once=True` (no asset scopes: `ONCE_CONSUMER_TARGETS`) the invocation is
  held: `reconcile_completion` accepts a consumption result (the target's
  receipt and changed rows: `--consumed RECEIPT [--changed-rows N]`),
  confirming every application of the hold with it and accepting each plain
  output unchanged, and is offered to recovery evaluators for such a task,
  so user code can look the operation up in the destination;
  `established_non_start` voids (`not_started`); `abandon` records the
  versions `skipped` (`abandoned`); `authorise_repeat` keeps the selection
  and the operation identity; `release_exclusion` without retry permission
  leaves the applications `admitted` and unselectable (W20, P32).
- **Target write scope.** Every task with a consumer port reserves the
  whole of each unpartitioned asset it records for its invocation (guard
  10), so one load at a time writes the target, and a held one keeps it
  until a resolution releases it.
- **Reprocess.** `rflow consumers reprocess NAME` increments the generation
  (target rebuild): every retained version is pending again and earlier
  applications remain as history. It is refused (`CONSUMER_BUSY`) while an
  invocation holds admitted versions.
- **Skip.** `rflow consumers skip NAME [--limit N]` records the oldest `N`
  (default 1) pending versions `skipped` with reason `operator`: they are
  not delivered and no longer kept for the consumer, and the rows are the
  record of the gap.

### 3.4 OpenLineage import

Import becomes a maintenance job on the deployment, like `lineage.emit`.

- Project file: `lineage.imports`, a list of named locations (a directory or
  an S3 prefix with the credentials reference that lineage destinations
  use). Job kind `lineage.import`, role family `lineage`.
- Tables `lineage_import` (name, location, per-object progress) and
  `lineage_occurrence` (import, object, position, raw bytes digest and size,
  event kind, producer event identity when present, state `raw` or
  `projected`). The raw segment is copied to the publication store and
  acknowledged first; projection into catalog rows is rebuilt from raw
  occurrences, so a crash between the two is repaired by the next step
  (S23). An occurrence is identified by where it was read, not by payload
  equality or run identity (S20). Late events project into the older date
  they name (P20).
- Imported events are never task authority: they write no attempt, no
  materialization and no evidence fact a condition can read.
- The fixed format support of the earlier route (OpenLineage 2.0.2, the
  facet support levels in `docs/development/openlineage-observation.md`) is
  carried over unchanged; the parser in `flow_model::observation` moves, the
  workspace store beneath it does not.

### 3.5 Store

Each port item adds its tables in its own store format, numbered in the
order the items land: CAP-01 is format **224** (`source`, `source_poll`,
the `reported/1` observed-schema format and the scope kind `source`), after
222 (worker identity); CAP-02 is **225** (`consumer`, `application`),
which landed after it; later items take the following numbers. The tables
`source`, `source_poll`, `consumer`, `application`, `lineage_import` and
`lineage_occurrence` are added to `schema::TABLES`, which renders SQLite
and PostgreSQL, and to the memory store. Mutation families
`CaptureMutation`, `ConsumerMutation` and `ImportMutation` join
`Mutation`. No lock is added: `source` rows are written under their scope
anchor (lock 8); a consumer takes an anchor of a second new scope kind
`consumer` at the same position (on PostgreSQL the scope advisory lock of
`@consumer/NAME`; SQLite and the memory store have one writer), taken in
name order, so selection and confirmation of one consumer are serial;
claim never waits on it (a contended consumer is a `scope_busy` wait).
`application` rows are deployment rows, not per-run rows: they outlive
their run's tombstone.

### 3.6 Authoring

Nothing is declared that the code already says.

```python
LANDING = asset("raw:orders", partitions=dynamic("order_batches"))

@task(assets=["raw:orders"], record_assets=True)
def extract(src=source("orders")):
    rows, cursor = read_after(src.cursor)
    if not rows:
        return src.empty(cursor=cursor)
    return src.batch({batch_key(rows): rows}, cursor=cursor, schema=schema_of(rows))

@task
def load(batches=LANDING.unconsumed(limit=16)):
    apply_to_destination(batches, operation=batches.operation_id)
```

`source(name)` and `ASSET.unconsumed(...)` are parameter defaults, the form
`ASSET.data(...)` already uses. The source name defaults to `FLOW.TASK`.
YAML: `inputs: {src: {source: orders}}` and
`inputs: {batches: {asset: "raw:orders", unconsumed: true, limit: 16}}`.
The engine learns the scope, the consumer and the port from these; there is
no reader template, no destination type and no per-destination
implementation. `@task(assets=...)` lists literal asset keys (the planner
reads the module without running it), not the `LANDING` name.

As implemented for CAP-01, the wire task carries `source: {parameter,
name?}` and the lowering puts it in `PlanSpec.sources` (task name to
`SourceSpec`), not in `TaskPorts`: a source is not an asset port. The
engine derives the `source` write scope at submission and never accepts a
declared one. The YAML input `{source: NAME}` lowers to the generated
module's `@task(source={PARAMETER: NAME})`, an option the planner accepts
only in a YAML-lowered module, so the module check that compares the wire
declarations with the source sees the same source.

### 3.7 Commands

Plural nouns on a deployment or project target; no alias of an earlier
form.

- `rflow sources list | show NAME | polls NAME | reset NAME`
- `rflow consumers list | show NAME | pending NAME | reprocess NAME | skip NAME`
- `rflow lineage imports list | show NAME | step` beside `rflow lineage emit`

Retired with their last bound case: every `rflow capture` and
`rflow observation` subcommand, `operator-inbox-delivery`, and the singular
`schedule` and `backfill` forms the capture journeys still use.

### 3.8 Crash and recovery

| Moment of the crash | Result |
| --- | --- |
| Capturing body running, nothing completed | The attempt expires; the source is unchanged; a retry reads from the same cursor. |
| Capture completion sent, answer lost | Completion is idempotent by commit identity: the repeat finds the poll row. |
| Two runs poll one source | The second waits on the scope, then reads the advanced cursor (W08, P24). |
| Consumer admitted, body not started | Applications stay `admitted` with the invocation; the retry reuses them. |
| Destination committed, completion lost | Section 3.3, "Lost acknowledgement". |
| Import: raw acknowledged, not projected | The next step projects from raw (S23). |
| Restore under a new incarnation | Sources, consumers and applications are restored with the deployment; `admitted` applications of attempts that were live are held, as protected work is today. Restore validation checks that every application names a stored materialization or a tombstone. |

### 3.9 Composition

- **Partitions.** Selection is by materialization identity, so it needs no
  calendar and reads sparse dynamic keys as they are (W05, W23). A port
  with `unconsumed` and a port with `mapping` are different ports of one
  task and may be combined.
- **Schedules, sensors, triggers.** A schedule or a sensor starts the
  extract; its cursor is the trigger cursor and is never the source
  checkpoint (P09). The trigger condition grammar gains a leaf "consumer
  NAME has pending versions", so a load starts for a backlog even when the
  newest poll was empty (W04, P25). Automation retention keeps a source or
  consumer row while a flow declares it; `project apply` shows consumers
  and sources added and removed, with pending counts.
- **Backfills.** A backfill over a consuming task selects as any run does;
  a held application refuses its scope as held once scopes do (P30).
- **Retention.** A landed version with a consumer and no `confirmed` or
  `skipped` application in its current generation (an `admitted` one
  counts as unconsumed) is kept by `retention.runs` and `retention.values`
  under a new reason `unconsumed`, beside `pending_consumer`, without
  limit. Only `rflow consumers skip` lets it go: the `skipped` application
  (reason `operator`) is the record of the gap. `source_poll` rows are trimmed by `retention.automation` except
  the newest per source (not implemented by CAP-01 or CAP-06: format 224
  keeps every `source` and `source_poll` row).
- **History, lineage, catalog.** Poll rows and applications are exported by
  `history.export`; `lineage.emit` adds the consumed input versions to a
  load's events; the catalog shows per asset version its consumers and
  their state, and per source its polls and schema history (W17, R32-H).

## 4. Port plan

One worker per item. Items 1, 2 and 5 can start now; 3 depends on 1 and 2;
4 on 2 and on once scopes, loss policy and asset write scopes being lowered;
6 on 1, 2 and 5; 7 is last.
Each item moves `current_binding.route` of its cases to `engine` and leaves
`verification_status` to the gate.

| Item | Boundary | Cases rebound | Deleted | Command forms retired |
| --- | --- | --- | --- | --- |
| CAP-01 Sources | Format 224 tables `source`, `source_poll`; `Envelope.capture`; scope kind `source`; completion; `reported/1` schema; facts `covered`, `changed`; SDK `source()`; YAML; `rflow sources`; three stores | W01, W06, W08, P23, P24 | `tests/installed/incremental_capture.py`, `ordinary_capture_declaration.py`, `ordinary_landing_schema.py`; `local_capture_inbox` poll tests; `python/rflow/capture.py`; `local_preview/ordinary_capture*`, `capture_workspace.rs` poll paths | `rflow capture init, record, poll, task-poll, task-receipt, checkpoint, freshness` |
| CAP-02 Consumers | Tables `consumer`, `application`; guard 8 selection; confirm, void, skip; `UNCHANGED`; fact `consumed`; SDK `unconsumed()`; YAML; `rflow consumers`; retention reason `unconsumed` | W05, W07, W09, W11, W12, W26, P26, P34 | `historical_capture_window.py`, `load_failure_pending.py`, `ordered_pending_postgres.py`, `noop_merge_consumption.py`, `grouped_inbox_delivery.py`, `grouped_postgres_inbox.py`; `flow_store::native_task::{consumption, catalog_read::exact_consumption, catalog_read::capture_window}` | `rflow capture pending, fetch, append-inbox-*, repair-landing`; `operator-inbox-delivery` |
| CAP-03 Automation | Condition leaf for pending versions; schedule and sensor journeys; backfill over a consumer; plan and apply output | W04, W23, P25, P09, R32-E, WP13 | `schedule_operator` capture tests; `trigger/catalog/scheduled_capture.rs`; `schedule_orders.rs`; `manual_orders_capture.rs` | `rflow capture scheduled-*, run-linked`; singular `schedule`, `backfill` once their other cases moved |
| CAP-04 Protected consumption | Applications as once targets; holds; reconcile from a consumption result; recovery evaluator offer; regrouping; target write scope | R32-F, S03, W10, W13, W14, W19, W20, W25, WP11, P05, P16, P29 to P33, P39 | `ordinary_postgres_orders_merge.py`, `ordinary_postgres_remote_destination.py`, `protected_once_inbox.py`, `manual_orders_capture_recovery.py`, `ordinary_postgres_ordered_inbox.py`, `competing_target_writers.py`; `flow_store::destination_inbox`; `flow_runtime::{protected_consumption, combined_consumption, capture_inbox}`; `orders_merge_operator`; `flow_store_postgres::{consumption, ordered_consumption}`; `python/rflow/_inbox_resolution.py` | `rflow capture ordered-*`; inbox recovery subcommands |
| CAP-05 Import | Tables `lineage_import`, `lineage_occurrence`; job `lineage.import`; project `lineage.imports`; `rflow lineage imports` | R32-G, S20, S21, S23, P20 | `s3_observation.py`, `standard_observation_journey.py`; `observation_operator.rs`; `flow_store::observation_receipts`; `flow_runtime::observation` store paths; `observation-local-profile.json`; `python/rflow/observations.py` | every `rflow observation` subcommand |
| CAP-06 Readers | History export, lineage emission and catalog pages for sources, polls, consumers, applications and imported occurrences; restore validation | W17, R32-H, R32-I | catalog commands `capture_window`, `exact_consumption`; `flow_store::{asset_capture, source_capture, freshness::capture_attestation}` | none |
| CAP-07 Close | The worked case end to end on both SQL stores; removal of what remains of the route; generated reference pages | R32-J | `flow_model::{native_consumption, native_selection, capture_policy}`, `flow_core::capture_order`, remaining capture code and the four capture runbooks and two reference pages | `rflow capture` and `rflow observation` dispatch entries |

A case listed with other old-route features (R32-E, H, I, S03, WP11, WP13,
P09) loses only its capture or observation dependency in the item named; it
reaches route `engine` when its other features have moved too.

**CAP-02 as delivered.** W05, W09, W11, W12 and P26 are bound to the
installed `engine_consumers` journey (SQLite and PostgreSQL) and the
consumer conformance cases. W07 (a batch's schema binding) waits for
CAP-01's reported schemas, and W26 and P34 (split units or a grouped
operation) for CAP-04's ordered consumers; their bindings are unchanged.
Deleted: `load_failure_pending.py`, `ordered_pending_postgres.py` and the
gate lanes `historical_capture_window --append-inbox`,
`postgres-orders-merge-trigger-refusal` and
`postgres-scheduled-orders-merge`, which no case bound any longer.
`historical_capture_window.py` stays as a module that
`protected_once_inbox.py`, `competing_target_writers.py` and
`grouped_inbox_delivery.py` import;
`noop_merge_consumption.py` (W10), the grouped journeys (W25, W26, P33,
P34), the `flow_store::native_task` consumption modules and the
`rflow capture pending, fetch, append-inbox-*, repair-landing` and
`operator-inbox-delivery` forms stay while those cases bind them. Once
targets and holds of consumer applications (a lost or cancelled dispatch of
a `once=True` consumer) are CAP-04's.

**CAP-03 as delivered.** The trigger grammar has the leaf `{consumer:
NAME, is: pending}` (trigger-only; gates are unchanged): `unknown`
(`consumer_not_registered`) before an apply registers the consumer,
otherwise true (`pending`) or false (`nothing_pending`), with the
generation, the pending count and the oldest pending version as its
evidence. A whole-asset trigger requests once per distinct evidence, so a
failed load is requested again only when the evidence changes; ingested
lineage events are never evidence. `rflow project plan` puts each flow's
declared and removed consumers (`added`, `kept`, `removed`, with the
pending count) and sources (with the revision) on its action, prints the
added and removed ones, and warns `CONSUMER_REMOVED` when a removed
consumer still has pending versions; `apply` prints them too. No store
change. W04, W23 and P25 are bound to the installed
`engine_capture_automation` journey (SQLite and PostgreSQL: a paused
schedule's ticks run a capturing task ordered by `{"any": ["materialized",
"covered"]}`, a consumer trigger loads the backlog an empty poll left, a
sequential backfill drains a consumer, a sensor's two automation-role jobs
start one evaluation and its cursor stays apart from the source's) and the
conformance case `a_consumer_trigger_requests_a_load_while_versions_are_pending`;
P09, WP13 and R32-E bind that journey in place of their capture steps and
keep their other old-route steps. Deleted: the `schedule_operator` test
modules `installed_public_batch_capture` and `installed_public_empty_capture`
and the gate lane `postgres-ordered-merge-sensor-race` (the
`ordinary_postgres_orders_merge.py --sensor-race` mode), which no case bound
any longer. Kept while cases bind them: `manual_orders_capture.rs` (R32-I,
S03), `schedule_orders.rs` and the other `schedule_operator` modules (R32-E,
W03, WP13 and the gate's timer lanes), `trigger/catalog/scheduled_capture.rs`
(the scheduled batch catalog that R32-E, R32-J and the trigger-launch
fixtures read), the `rflow capture scheduled-*` forms (R32-E's
`automation_independent_hosts`, R32-J's `worked_case_sqlite`,
`ordinary_postgres_orders_merge.py`), `run-linked` (`ordinary_capture_link`)
and the singular `schedule` and `backfill` forms.

**CAP-04 as delivered.** No store change (format 229 is unused): an
application's reason is free text, and `not_started` (a `void` row after
`established_non_start`) and `abandoned` (a `skipped` row after `abandon`)
are new reasons. `@task(once=True)` on a task with a
consumer port makes its `admitted` applications its once targets: the
engine plan refuses asset scopes beside a consumer port
(`ONCE_CONSUMER_TARGETS`) and `once=True` without one
(`ONCE_WITHOUT_TARGET`), and `protect::once_rows` writes no once admission
for it. Submission gives every consumer task a whole-asset write scope on
each unpartitioned asset it records (`consumers::target_scopes`). A lost or
failed-after-start dispatch is held with its applications `admitted`;
`consumers::follow` maps the resolutions to the applications as section 3.3
says. `reconcile_completion` takes a consumption result,
`rflow recovery resolve --consumed RECEIPT [--changed-rows N]`, or from a
recovery evaluator `Recovery.reconcile_completion(reason, receipt=...,
evidence=..., changed_rows=...)`: `consumers::reconciliation` builds the
envelope (each port confirmed whole with the receipt, each plain slot
`unchanged`, a commit digest over the fence and the result), and the hold
context gains `consumption` (per consumer: generation, sequence, operation,
count, versions; `Hold.consumption`). `allow: [reconcile_completion]` is
accepted; acceptance refuses it `not_offered` for a task with no consumer
port. Bound to `tests/installed/engine_protected_consumers.py` (SQLite and
PostgreSQL) and the `protected_consumers` conformance cases: R32-F, W10,
W13, W14, W19, W20, W25, WP11, P05, P16, P29 to P33 and P39, route
`engine`. Not met: S03 (a missing retained artifact before selection; it
keeps its mixed binding with `manual_orders_capture_recovery.py`, which
R32-I also binds), and W26 and P34 (ordered units inside one load group: an
engine consumer has no ordered-unit splitting or explicitly grouped
operation policy; their bindings to the grouped inbox journeys are
unchanged). P30's backfill clause is not exercised (the load task is not
partitioned). Deleted: `protected_once_inbox.py`,
`competing_target_writers.py`, `ordinary_postgres_remote_destination.py`
(its proxy moved to `tests/installed/postgres_proxy.py` for the journeys
that import it), `tools/test-once-only-cases.sh`, `test-regroup-cases.sh`,
`test-resource-expiry-cases.sh`, `test-target-writer-cases.sh`,
`tests/installed/protected_exclusion_release.sh`, the
`--paused-held` and `--restart-held` modes of
`ordinary_postgres_orders_merge.py`, and the gate lanes
`protected_once_inbox`, `competing_target_writers`,
`noop_merge_consumption`, `ordinary_postgres_orders_merge`,
`postgres-ordered-hold-restart`, `postgres-ordered-hold-paused`,
`postgres-once-only-repeat-refusal` and `postgres-remote-destination`.
Kept while bound: `manual_orders_capture_recovery.py` (R32-I, S03),
`ordinary_postgres_ordered_inbox.py` (W07, WP13),
`ordinary_postgres_orders_merge.py` (R32-J's worked-case lanes and
`web/catalog/postgres_ordered_browser_test.py`, R32-J and W17),
`noop_merge_consumption.py` (a module `worked_case_sqlite.py` imports,
R32-J), `historical_capture_window.py` (`grouped_inbox_delivery.py`), and
with them `flow_store::destination_inbox`,
`flow_runtime::{protected_consumption, combined_consumption, capture_inbox}`,
`orders_merge_operator`, `flow_store_postgres::{consumption,
ordered_consumption}` and the `rflow capture ordered-*` forms. The inbox
recovery subcommands (`serve-inbox-once`, `reconcile-inbox`,
`serve-seal-once`, `seal-non-start`) and `python/rflow/_inbox_resolution.py`
are no longer used by any binding or installed journey but are not yet
deleted: they share `commands/recovery/inbox_service.rs` with the stop,
eligibility and repeat services and are exercised by the native
`flow-cli/tests/inbox_recovery.rs` and `local_capture_inbox` suites.

**CAP-05 as delivered.** Store format **228** adds `lineage_import` (one
row per import and object: location, bytes consumed, their SHA-256 and the
record count) and `lineage_occurrence` (import, object, byte position,
length, a deployment-wide arrival `ordinal`, SHA-256, the exact raw bytes,
`kind` `run`, `job`, `dataset` or `invalid` with its code, event type, time,
producer and `runId`, state `raw` or `projected` and the projection). They
are written through the store's `Session` SQL
(`flow_store_api::lineage_import`) under one exclusive lock, not a
`Mutation` family; the raw bytes are kept in the store, not copied to a
publication store. An acknowledgement applies only if the object's stored
progress is the one the reader started from, so two importers never record
a record twice. `flow_engine::lineage_import` reads the applied imports,
splits records (an unterminated directory tail waits), classifies them with
the `flow_model::observation` parser and computes the claims (runs with a
terminal state that later non-terminal events never replace, jobs,
datasets, edges, the latest arrival per facet) when they are read, from the
projected occurrences, not as catalog rows. The worker's external hook
(`local_preview/lineage_import.rs`) reads a directory or S3 prefix, projects
`raw` rows first, and reports the objects that advanced as `IMPORT:OBJECT`
items; `RUSTFLOW_LINEAGE_IMPORT_CRASH=after-raw` stops a step after its raw
commit for the S23 journey. Bound: R32-G, S20, S21, S23 and P20 to
`tests/installed/engine_lineage_import.py` (SQLite, PostgreSQL, S3) and the
`lineage_import` conformance cases; S20's export and complete facet fixture
inventory are not met (CAP-06 exports imported occurrences). Not applied
yet: `retention.imported-lineage` (imported rows are kept), and an import
reads only the location it was first read from. Deleted:
`tests/installed/s3_observation.py`, `standard_observation_journey.py` and
the gate lane `s3-observation-route`. The `rflow observation` commands,
`python/rflow/observations.py`, `observation_operator.rs`,
`flow_store::observation_receipts`, the `flow_runtime::observation` store
paths and `observation-local-profile.json` stay: the catalog browser
journeys bound by R32-H and R32-W17 build their observation catalogs through
`tools/tests/test_standard_observation_journey.py`, which drives them.

**CAP-06 as delivered.** No store change (format 229 is unused). The shared
reader snapshot (`flow_store_api::read::snapshot`) carries the capture rows
(`read::capture`): sources with their polls and the reported schemas they
name, consumers with their counts and applications, and imports with their
occurrences (raw text up to 64 KiB each; above, the size only). A run scope
holds that run's polls and applications. Readers:

- **Catalog.** `rustflow.read/2` (still 2.3; optional additions) gains the
  collections `sources` (relation `polls`, newest first; `schema_history`
  with each schema's fields), `consumers` (relation `applications`, newest
  generation and version first) and `lineage_imports` (relations
  `occurrences` and `claims`, `native_authority: false`, no location), and
  each materialization lists its `consumers`. The web app's **Capture** page
  and the asset page show them.
- **History.** A run manifest carries its `polls` and its decided
  (`confirmed`, `skipped`) `applications`, in the digest only when present.
- **Lineage.** A consuming attempt's input dataset carries
  `rflow_consumed` (`level: pinned`, the versions given, bounded at 64 like
  `rflow_slices`).
- **Restore.** Validation checks that a source's revision is its newest
  poll, each poll's commit names an attempt or its run's tombstone, and each
  application names a stored materialization or one that retention removed
  with its run (its attempt gone, and the store has removed runs: an
  application does not name its producer's run). An empty
  poll's acceptance and a consumer's `UNCHANGED` acceptance keep no
  required output; validation no longer reports them.

Bound: `tests/installed/engine_capture_readers.py` (SQLite, PostgreSQL) and
`web/app/tests/capture_readers_test.py` (both) to R32-W17, R32-H, R32-I and
S20's export clause; the `reader` and `consumers` conformance cases. R32-W17
and R32-H no longer name the observation browser journeys
(`installed_observed_transform_browser_test.py`, `native_browser_test.py`),
so no acceptance case binds `tools/tests/test_standard_observation_journey.py`
(the gate's `observed-transform-browser` lane and `observation` supplement
still run it); CAP-07 can delete them with the `rflow observation` route. Not applied:
the `source_poll` trim and `retention.imported-lineage` (every poll and
imported row is kept). Not deleted, still bound: the catalog
`capture_window` commands (R32-I's `incremental_capture.py` publishes
attested capture catalogs through `publish-managed --attested-capture-pins`),
`exact_consumption` (its projection serves that path; R32-J's
`native_consumption_browser_test.py` runs its fixtures),
`freshness::capture_attestation` (the same R32-I journey's `rflow capture
freshness`), `source_capture` (the frozen old-route runtime and PostgreSQL
store) and `asset_capture` (`rflow asset capture`, which the old-route
checked SQL and joined asset graph runbooks still use). They go with
CAP-07.

## 5. Decisions

The user answered the open questions on 2026-12-31:

1. **Where a new consumer starts.** At the beginning: every retained
   version is pending. `rflow consumers skip` moves an existing consumer to
   "now", and the optional `start` policy sets a start date or instant.
2. **Several unconsumed versions of one partition.** `latest` by default;
   `versions: all` processes every version in arrival order.
3. **A held or running earlier selection.** `arrival` order by default:
   later versions wait behind it; `order: independent` opts out.
4. **Landed versions nobody has consumed yet.** Retention keeps them without
   limit; only an explicit command expires them and records a gap.
5. **Rebuilding a target.** Only `rflow consumers reprocess`.
6. **Imported OpenLineage events.** Catalog evidence only at beta; an
   imported event never satisfies a condition or triggers a run.
