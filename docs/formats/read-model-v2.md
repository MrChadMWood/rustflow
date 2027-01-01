# `rustflow.read/2`: the export read model

**Status:** current. Machine-readable contract:
[`schemas/read/2/read-model.schema.json`](../../schemas/read/2/read-model.schema.json)
(JSON Schema 2020-12). The design rationale is
[`docs/development/web-app-design.md`](../development/web-app-design.md)
§6 and §10.

Every *body* of a published export is exactly what a future live
`GET /v1/...` read API would return. On disk, bodies are packed into
bounded, compressed, content-addressed packs. Only the browser's source
layer (`web/app/src/source/static.ts`) knows that layout; a live
`HttpSource` would map the same calls onto HTTP routes and return the same
bodies.

Version 2 replaced the one-file-per-body layout of `rustflow.read/1`, which
needed about 2.6 million files and 10 GB for 100,000 runs. There are no
`/1` readers to keep: the app is published with every export.

## Files

- `catalog-v1.json` is the head: the `export` resource as plain JSON (at most
  512 KiB). It is replaced last, by rename, so a reader sees either the
  previous or the next generation.
- `generations/<generation>/root.json` is the same root, sealed.
- `generations/<generation>/packs/<sha256>.json.gz` holds every other body.
  A pack is one gzip member whose content is the UTF-8 JSON object
  `{"schema": "rustflow.read/2", "generation", "kind": "pack", "bodies": [...]}`.
  `sha256` and `size` are those of the uncompressed JSON (at most 2 MiB).
  A reader decompresses the stored gzip bytes (or accepts the JSON itself
  when a host already decoded them), then refuses any pack whose size or
  SHA-256 differs or whose `generation` is not the pinned one.
- `index.html`, `app.js`, `app.css` and `app-layout.js` are the web app.

The exporter fills packs in reading order up to about 512 KiB of JSON (about
35 to 75 KB stored), so one run's resource and its relation pages share a
pack, and one asset's resource, relations and summary share a pack. Each
collection, index leaf and derived section starts a new pack. Each body is
at most 512 KiB of JSON.

Measured with 100,000 runs, 1,000,000 attempts, 5,000 lineage edges and
100,000 materializations over 5,000 assets: 12,544 packs (12,551 files with
the root and the app) and 305 MB stored, from 5.7 GB of JSON. 20,000 runs
take 2,573 packs and 62 MB.

## Cursors

A cursor names one body:

- `{"pack": "<sha256>", "size": <bytes>, "body": <index>}`: body `index` of
  the pack with that uncompressed SHA-256 and size;
- `{"body": <index>}`: body `index` of the pack that contains the cursor.

An object with exactly these members is a cursor wherever it appears in a
body; no other object has them. Cursors are opaque to views: a live API
returns token strings instead, and `page.next`, `links`, root listings and
index rows hold whichever form the transport uses.

## Envelope

Every body is `{schema: "rustflow.read/2", generation, kind, ...}`:

| `kind` | Body |
| --- | --- |
| `resource` | `data`: one resource |
| `page` | `data[]`, `page {number, size, count, total, next}`, plus `collection` (canonical listing) or `subject` (a ref) and `relation` |
| `derived` | `name`, `derived_from[]`, `data`, and `page` when paged |

Page rows are resources, except relation pages that list refs. Pages hold at
most 500 rows (200 in relations) and about 192 KiB.

## Identity and references

IDs are native public identities, unchanged. Relationships are typed refs
`{type, id, deployment?}`. The invocation ref is the native triple
`{type: "invocation", deployment, run, revision, task}` and has no `id`. On a
resource, `deployment` is a ref object; on a ref it is the deployment ID
string.

## Absence

- A missing field or `null`: not known in this export.
- `[]`, an empty page or a zero total: known to be none.
- A collection or relation that is not present: not exported.
- `root.coverage` holds per-domain codes (`complete`,
  `complete_within_window`, `outside_window`, `not_evaluated`, `not_claimed`, `not_proven`,
  ...). A domain that is not complete is shown as not evaluated, never as
  none.

Enumerations are open: readers render an unknown value as "Other: value".
Instants are RFC 3339 UTC strings named `*_at`; durations are integer
milliseconds named `*_ms` (decision D7).

## Resources

`rflow catalog export-workspace` (SQLite) and `export-workspace-postgres`
emit, for up to eight native sources of one workspace, each read in one
read-only snapshot, the collections below. A source is an execution-engine
deployment or a PreviewStore store: `export-workspace` reads each SQLite file in
its format, and a PostgreSQL profile pins one deployment, found in the engine
schema `flow_native_v2` or the old schema `flow_native_v1`. Engine and
PreviewStore deployments of one workspace share its namespace and mix in one
generation.

`rflow catalog export-engine DIRECTORY (--db PATH ... | --postgres)` emits the
same generation from up to eight execution-engine (v2, format 200)
deployments only. One reader in `flow-store-api` (`read::snapshot`) reads runs,
invocations, edges, attempts, acceptances and output metadata with the same
statements on SQLite and PostgreSQL; only that source changed, so the web app
is unchanged. Engine invocation states map directly to the public statuses
(`waiting`, `ready`, `running`, `deferred`, `retry_waiting`, `succeeded`,
`failed`, `skipped`, `upstream_failed`, `cancelled`, `blocked` for `held`);
named DATA inputs between accepted successes are `verified` lineage edges
(`input_route` `ordinary_inputs`); CONTROL edges stay predecessors. Asset
materializations and check results that the engine recorded are exported
(format 212; see [Engine asset materializations](#engine-asset-materializations)).
Engine automations (store format 216) fill `automations` and their
`automation_evaluation` relation: kind, flow, state, `definition`, `spec`,
`managed_by`, `next_due_at`, `last_evaluated_at`, `last_result`, the latest
`explanation`, `evaluations` and `requests` counts, `request_counts` by state
and a page of `requests` (key, state, reason, run); an evaluation adds
`requested`, `explanation` and `run`. A run an automation started has a
`trigger` with `kind`, `source` (the automation), `key`, `scheduled_at`,
`upstream` (a run ref) and `evaluation`. The engine does not record recovery
holds in this source yet, so that collection is empty.

Ordered streams (store format 217) fill `streams`: each `stream` names its
declared `start`, `newest_with_facts` (the newest position whose unit holds
a fact), the operator `marks` (action, position, value, actor, explanation,
time) and `counts` of units, units with facts, occupants and open occupants.
Its `units` relation lists each `stream_unit` newest position first: its
immutable `label`, `facts`, `grouped`, the `evidence` that wrote them (the
accepted commit, its run and task), and the `occupants`, the invocations that
hold the unit with their status. An ordered or gated invocation adds `order`
(each unit it occupies: stream ref, position, label) and `gate_decisions`
(each admission decision: epoch, `admitted`, `skipped` or `failed`, the
evaluated gate tree as stored, `cut_at` and `decided_at`). Root coverage
`streams` is `complete` when every source is an engine source and
`not_recorded` when none is. Stream names may hold `/`, so streams have no
`id_index` entry; the `streams` collection lists them in name order.

Capture (CAP-06 of `docs/architecture/capture-consumption.md`, store
formats 224 to 228, engine source) fills three collections. A `source` names
its `revision`, opaque `cursor`, the `flow` and `task` of its newest poll,
its current `schema` digest, the `schema_history` (each reported schema with
the first poll that reported it, its `format` and `fields`) and `counts` of
polls by coverage and of landed versions; its `polls` relation lists every
`source_poll` newest revision first: `coverage` (`batch`, `empty` or
`reset`), the accepting `commit`, `run` and `epoch`, the `cursor` after it,
the `range` and `gap` documents the task reported, the reported `schema`,
`schema_changed`, `landed` and, for a reset, `actor` and `reason`. A
`consumer` names its asset, task and parameter, its policy (`versions`,
`order`, `start`, `limit`, `allow_empty`), its current `generation` and the
`counts` of that generation (`pending` is derived from the store at the
cut). Its `applications` relation lists each version given to a generation:
the `materialization` it names, `state` (`admitted`, `confirmed`, `skipped`
or `void`) and `reason`, the selecting `run`, `epoch`, `operation` and
`sequence`, and for a confirmed version the `confirmed_commit`,
`changed_rows` and `receipt`. Each materialization adds `consumers`, every
consumer generation given that version with its state, reason and run, and
`current` for the consumer's current generation. A `lineage_import` names
its `location_kind` (`directory` or `s3`; the location itself is not
exported), its object, byte, occurrence, invalid and raw counts and its claim
counts; its `occurrences` relation lists each imported record where it was
read (object, position, length), its arrival `ordinal`, SHA-256, `kind`,
error code, event type, time, producer and `runId`, state, and its exact
`text` when the record is UTF-8 and at most 65,536 bytes (null otherwise;
`rflow lineage imports show --raw` reads it from the store). Its `claims`
relation holds the `lineage_claim` rows computed from the projected
occurrences (`kind` `run`, `job`, `dataset`, `edge` or `facet`, each naming
the occurrences it rests on). An import is an observation, never native
authority: `native_authority` is always `false` and no claim is a run,
attempt or materialization of the deployment. Root coverage `capture` is
`complete` when every source is an engine source and `not_recorded` when
none is. Capture names may hold `/`, so these resources have no `id_index`
entry; their collections list them in name order.

Partitions (store format 217, engine source): an asset bound to a domain has
one `partitioning` dimension named by the domain with its `kind` (`static`,
`dynamic`, `time` or `multi`), the `revision` read and its `state` (`active`
or `retired`), and for a static domain its declared keys as `values`; each
materialization of a slice is a `partition` row (`materialized`, or
`completed_empty` for accepted empty coverage). A partitioned run adds
`partitions`, each domain its plan uses as pinned at submission (`domain`,
`kind`, `revision`, the parsed `selection` or null, `count`), and an
invocation whose admission pinned input slices adds `asset_inputs`
(`parameter`, asset ref, `partition_key`, `state` `bound`, `empty`, `missing`
or `out_of_range`, the `record` it read, `source_run` and `epoch`). The
browser's run page shows both, and the asset's partitions view lists every
declared key of a static domain, a key without a record as missing.

| Collection | Resource and relations |
| --- | --- |
| `deployments` | `deployment`; relation `runs` (refs) |
| `runs` | `run` (status, trigger, revisions, `created_at`/`started_at`/`finished_at`, counts, `by_status`, `plan_budgets`); relations `invocations` (full invocation resources in revision and task order) and `attempts` |
| `tasks` | `task` (one per deployment and task name: definition digests, retry policy, counts; on an engine source also code location, description, declared inputs, outputs and roles); relation `attempts`, newest first |
| `workers` | `worker` (logical ID, runtime, host, capacity, registration, last activity); relation `attempts`, newest first |
| `assets` | `asset` (partitioning, producer, checks, `summary`); relations `materializations`, `coverage_records`, `partitions`, `check_results` and, from an engine source, `schema_history` |
| `materializations`, `coverage_records` | accepted outputs, with `version`, bytes and `accepted_at` |
| `check_results` | accepted check proposals against an exported materialization |
| `recovery_holds` | `recovery_hold` (open or resolved, every declared write in `scopes`, the release in `history`; an asset scope that names no exported asset keeps its native name in `asset_key`) |
| `automations`, `automation_evaluations` | registered schedules and fenced sensors with their evaluations; relation `evaluations` |
| `streams` | `stream` (start, marks, counts) from an engine source; relation `units` (`stream_unit` resources, newest position first) |
| `sources` | `source` (revision, cursor, task, `schema_history`, poll counts) from an engine source; relation `polls` (`source_poll` resources, newest revision first) |
| `consumers` | `consumer` (asset, task, parameter, policy, generation, counts) from an engine source; relation `applications` (`application` resources, newest generation and version first) |
| `lineage_imports` | `lineage_import` (location kind, counts, `native_authority: false`) from an engine source; relations `occurrences` (`lineage_occurrence`, by arrival) and `claims` (`lineage_claim`, runs, jobs, datasets, edges and facets) |
| `lineage_edges` | execution DATA-input edges, retained predecessors, and task-to-asset materialization edges |

Invocations and attempts have no top-level collection: they are reached
through their run (`run.links.invocations`, `run.links.attempts`), their task
and worker (`links.attempts`), and an invocation's own relations
(`attempts`, `inputs`, `consumers`, `materializations`). `inputs` lists the
lineage edges into an invocation; `consumers` (since 2.1) lists the same
edges from the producer's side, the invocations that read its accepted
outcome. Each edge carries the commits of both receipts (`from_commit`,
`to_commit`), so the web app's **Task receipt lineage and impact** card
follows a run's supplied DATA inputs one hop at a time in either direction
and checks that both ends record the same edge. An empty relation is not a body:
the resource's `counts` record zero and its `links` omit the relation, which
means known none.

Derived bodies: the `id_index` of `deployments`, `runs`, `tasks`, `workers`,
`assets`, `recovery_holds` and `automations`; `search` (two-character prefix
shards over assets, tasks, exported runs (by whole run ID), workers and
automations); `facets` over assets; `lineage` adjacency at task and asset
grain; the rollups `asset_status`, `task_daily`, `run_daily`,
`worker_hourly` and `open_work`; and one `asset_summary` per asset (the
newest rows of each asset relation and its status, so an asset page reads the
index leaf, the asset and the summary from one pack).

An invocation is addressed by its ref through the run index: the reader
finds the run `{type: "run", id: ref.run, deployment: ref.deployment}` and
the row of its `invocations` relation with the same revision and task. When
that relation has more than one page (a run of up to 100,000 tasks has about
500), `run.links.invocation_pages` names a derived `invocation_pages` body
listing each page as `{first, last, ref}` with `{revision, task}` bounds, so
the reader reads that body and one page.

`plan_budgets` is `{revision, task_ms, exchange_ms, staging_ms}`, the budgets
recorded beside the run's plan revision (stock PreviewStore plans on SQLite and
PostgreSQL), or null. An execution-engine run's is null: its task budget is
each invocation's attempt timeout (`attempt_timeout_ms` in `rflow inspect`). A
live API answers `GET /v1/invocations/...` with that row as a `resource`.

### Statuses

Native states are mapped once by the exporter. An accepted invocation is
`succeeded` or `failed`; claimed is `running`; held is `blocked`; cancelled
is `cancelled`; a ready invocation whose last attempt failed with a retry is
`retry_waiting`, after a deferral `deferred`, and otherwise `upstream_failed`
when a predecessor can no longer succeed, `ready` when every predecessor
succeeded, or `waiting`. An expired attempt is `unknown_effects`. A run is
`running` while any invocation runs, `blocked` while any is held, `running`
or `queued` while work remains, then `failed`, `cancelled` or `succeeded`.

### Index keys

Index keys are unique. A key is the native ID followed by `/`-joined
qualifiers: `run/deployment`, `worker/deployment`; assets and deployments
use their ID. Native keys never contain `/`, so every resource with one
native ID lies between `id` and `id + "/￿"`. Leaves hold up to 1,000
rows `{key, ref, resource}`. When a collection has more than 64 leaves, the
root lists `id_index_ranges` bodies whose rows are the leaf ranges, so a
100,000-run root stays small.

### Window and publication

Runs, invocations and attempts cover the window on the root. A run is in
the window when it is one of its flow's newest `runs_per_flow` runs (by
creation, then run ID; a run's flow is its registered flow name, else its
first plan revision) or was created at or after `from`, `days` before the
anchor `to`. The anchor (`anchor: "newest_recorded"`) is the newest instant
the selected sources record (an invocation's submission, an attempt's
ready, claim or end, a receipt's acceptance), so the window is a function of
the evidence, not of the export's clock; `days: 0` means only the count
rule. A run whose creation is not recorded is always included. The window
states `runs` (every run of the sources) and `runs_in_window`. A run outside
the window is still in the runs ID index (`outside_window: "indexed"`): its
resource has `coverage: "outside_window"`, its status and counts and no
relations, so a reader never reports it as missing. Assets,
materializations, holds, checks and automations are always complete.

The generation ID is derived from the content: `native-` and the first 32
hex digits of SHA-256 over the read schema, `format.version`, the exporter
version, the cut digest and the export options (failure messages and the
window). `captured_at` and `published_at` are not part of it, so exporting
an unchanged store again names the served generation and writes nothing.
Registered workers that ran no exported attempt or receipt are not read:
the `workers` collection holds the workers of exported attempts, and a
worker that only registered changes neither the cut nor the generation.

`published_at` and `previous_generation` describe the publication. Packs are
streamed into the staged generation as they fill, then read back,
decompressed and verified and the filesystem synced before the head is
switched; a refused export removes its unreferenced generation and keeps
the previous head. A process stopped before the head moves leaves the
previous head valid and a partial `generations/<id>/`, which the next export
of the same content removes and restages. Older generations are removed
only after the head has moved and the destination has been synced: an
export with `--keep-generations N` keeps the served generation and up to
`N - 1` predecessors along `previous_generation`, and every export removes
generation directories that no head can serve (a leftover `root.tmp` or no
sealed root), never the one the head names.

Publishing streams: a body is serialized into the one open pack (at most
2 MiB), and a sealed pack is compressed, written and dropped; a paged
listing is sized in one pass (buffering at most 32 MiB of rows) and written
in a second. Memory beyond the native sources read for the cut is
projection state that grows with the records (run order, attempt order,
index keys, lineage edge digests and the search, rollup and asset status
rows), not with the bytes written. Measured peak resident memory above the
read sources: 0.36 GB at 20,000 runs and 0.71 GB at 100,000 runs with
1,000,000 attempts (sources 0.29 GB and 1.40 GB).

### Plan and value facts

Since 2.3 an execution-engine source also exports what its stored plans and
output rows already state. One function of the reader snapshot derives them
(`plan_facts::facts` in `flow-cli`), so a lineage or contract reader of the
same snapshot reuses it rather than reading the store again. Each fact is a
name, digest, size or line number: never a value, a parameter value or a
local path, and source text only in `code.source`, with `--source`
(`generate.source-in-exports: true`).

A task's facts come from the newest plan revision its retained invocations
ran; `code.revision` names it.

- `code` is `{ref, revision, kind, module, function, file, line, bundle}`.
  `kind` is `python-bundle/1` or `python-installed/1`. `file` is relative
  to the source bundle root and `line` is the 1-based line of the `def`,
  found by a passive scan of the module's own file in the bundle the plan
  carries; nothing is imported or run. `ref` is `file:line`, or
  `module.function` when the function is not a top-level definition of the
  module's file or the module is installed (then `file`, `line` and
  `bundle` are null). `bundle` is the source bundle's digest.
  With `--source` (the `catalog.export` job passes it under
  `generate.source-in-exports: true`) `code` also has `source`: the
  function's text in the bundle, from its first decorator through its body,
  cut at 32 KiB with a `# [truncated]` line; absent for an installed
  module and for a plan revision a run of a flow with `source-in-exports:
  false` used. The option is part of the generation identity.
- `description` is the function's docstring, cleaned as `inspect.cleandoc`
  does and cut at 4,096 bytes (marked ` [truncated]`); null when there is
  none.
- `retry_policy` is the stored policy (`max_retries`, `delay_ms`,
  `backoff`, `max_delay_ms`, `jitter_permille`, `retry_on`), or
  `{"max_retries": 0}` when the task declares none.
- `inputs` lists the declared DATA inputs in plan order as `{parameter,
  task, slot, optional}`; `outputs` lists the declared slots as `{slot,
  required, codec}`, where `codec` is the descriptor's `id/version`
  (`default/1`, `json/1`, `pickle/1` or a custom codec).
- `roles` lists, per parameter bound to a structured asset in that
  revision, `{parameter, asset, roles, uses, uses_origin}` (R32-SC23).

An invocation has `outputs`: one `{slot, bytes, version, codec,
representation, format, schema}` per value its accepted commit stored, from the
output rows; `[]` when nothing was accepted. `version` is the deployment's
keyed version ID of the value (32 hexadecimal digits; see "Version IDs" in
[local-preview-native.md](local-preview-native.md)), never its content
digest, and an engine source's `outcome_digest` is the keyed outcome ID of
the same form. Equal values of one deployment share a `version`; versions
of two deployments never match, and no reader can check bytes against one. `representation` is `inline` or
`external`. `format` is the encoding an inline default-codec value announces
in its leading tag (`arrow/1`, `npy/1`), `value/1` for one without a tag, and
null for an external value or a declared codec. The tag is compared inside
the reader's statement, so no value byte leaves the store. `schema` is the
schema the worker observed when it encoded the value (store format 215; see
[Observed schemas](#observed-schemas)), else null; a value whose bytes
were not read takes its `format` from it.

A run's `job` is the registered flow it was submitted as (`rflow deploy
submit --flow`), else the module of its plan's code.

The facts are part of the source cut, so an unchanged store keeps its
generation, and two exports of one store differ only in their capture time.
A PreviewStore source records none of them: its tasks keep `code`,
`description`, `inputs` and `outputs` null and its invocations have no
`outputs`.

#### Acceptance cases

- R32-G01-1 Three-task facts: a three-task engine export states each task's
  bundle-relative file and `def` line, its docstring, its retry policy and
  declared slots, and each accepted value's slot, size and digest.
- R32-G01-2 Repeatable export: two exports of one store name one generation
  with the same packs, differing only in capture time.
- R32-G01-3 Unchanged identity: with unchanged evidence the content-identified
  generation is unchanged (`unchanged: true`), as PC08-1 requires.
- R32-G01-4 No values: no value byte, parameter value, source text or local
  path appears in any exported body.

### Declared asset fields

Since 2.3 an asset that its plan declares with a `description`, `owners` or
`tags` (`asset(key, description=, owners=, tags=)` or the same YAML keys) has
them in the export. They come from the structure part of the stored plan
revision, so they cost no new store field and are part of the source cut. When
several revisions declare the asset, the newest one any invocation ran
(by submission time) is used.

- `description` is the declared text; `owners` lists the owner names in
  declared order; `tags` lists each tag as `key` or `key:value`. These keep
  the 2.3 string types the asset row always had.
- `declared` is `{origin, deployment, revision, description?, owners?,
  tags?}`: `origin` is `declared` (the author wrote it; nothing was observed
  or inferred), `deployment` and `revision` name the plan revision, `owners`
  is `[{name, type?}]` and `tags` is `[{key, value?}]`, as written.

A field the declaration omits is absent from `declared`, and an asset
declaring none of them has no `declared` object and keeps `description`,
`owners` and `tags` null, as before. Nothing is filled with an empty string or
list. The asset status rollup carries the same `owners`, `tags` and
`description`. No data contract is generated from these fields.

`rflow catalog openlineage-engine` reads the same snapshot and puts these
fields on the one declared OpenLineage 2-0-2 `DatasetEvent` of each bound
asset and plan revision (R32-G03), named by the asset key in the deployment's
job namespace `rflow://ID`, as the standard
`documentation` (1-1-0, `contentType` `text/plain`), `ownership` (1-0-1) and
`tags` (1-0-0, `source` `declared`; a key-only tag has the value `true`)
facets, each present only when declared, and the RustFlow `rflow_asset` facet
with `level` `declared`, the `asset` key, the `planRevision`, its `roles` and
its `bindings` (see
[OpenLineage identities and facets](local-preview-native.md#openlineage-identities-and-facets)).

#### Acceptance cases

- R32-G07-1 Declared owner: an owner declared in Python appears in the
  catalog asset and in the OpenLineage `ownership` facet, marked `declared`.
- R32-G07-2 Omitted fields absent: an asset declared without the fields has
  no `declared` object, null `description`, `owners` and `tags`, and no
  `documentation`, `ownership` or `tags` facet on its dataset event; a
  declared field never appears empty.
- R32-G07-3 Refused shapes: a description, owner or tag of the wrong shape is
  refused before anything is stored, with `INVALID_ASSET_METADATA` naming the
  asset and the key, at the Python line or YAML location.
- R32-G07-4 One plan: Python and YAML (manifest or assets file) declaring the
  same fields produce identical plan assets.

### Engine asset materializations

Since store format 212 the engine records each asset materialization of a
`record_assets=True` task, and one verdict per check it declares, in the
transaction that accepts the task's success (`rflow run` with no artifact
root, on SQLite and PostgreSQL). An engine source exports them through the
existing 2.3 relations, so no field is new and the format stays 2.3:

- each `materialization` is the asset's recorded output: `id`
  (`materialization:sha256:...`, from the deployment namespace, commit,
  asset key and partition), `asset_binding` the asset key, `coordinate` the
  output slot, `commit`, `producer` and `run`, `version` the keyed version
  ID of the stored value (never its content digest) and `metadata.bytes`
  its stored size. An asset's `materializations` relation, its
  `latest_materialization` and its partitions are newest first by
  acceptance time, then by the later commit;
- each `check_result` names the declared `check` and `severity`, its
  `verdict` (`pass`, `fail`, `error` for a check the task could not
  evaluate, `not_run` for one it reported nothing for) and `outcome`
  (`passed`, `failed`, or `unavailable` when not evaluated); the newest
  result per check decides the asset status: a failed `error` check makes
  it `check_failed`, a failed `warn` check counts as warned, and an
  unevaluated check is never counted as passing.

An asset a task only binds (structural columns) is declared, never
materialized: it has no `materializations`.

### Observed schemas

Since store format 215 the worker records the schema of each accepted
`arrow/1` and `npy/1` default-codec value as it encodes it (field names,
types, nullability and rows; dtype and shape), stored once per digest; the
rules, including what records nothing, are in
[local-preview-native.md](local-preview-native.md#observed-schemas). An
engine source exports them, with no value byte:

- an invocation output's `schema` is `{digest, format, fields, dtype, rows,
  shape}`: `fields` (Arrow) lists `{name, type, nullable}` in order, with
  `fields` for struct, list and map children, `rows` the row count; `dtype`
  and `shape` describe an `npy/1` value; the others are null. A value with
  no observed schema has `schema: null`;
- a materialization of an Arrow value has `metadata.rows`;
- each asset of an engine source has the relation `schema_history`: one
  `schema_observation` per digest its materializations had, newest first by
  the latest materialization with it, with `id`, `asset`, `digest`,
  `format`, `fields` (or `dtype`), `rows` and `shape` of that
  materialization, `observed_at` (its acceptance time), `provenance:
  observed` and `materialization`. A column type change is a second
  observation; both remain;
- the root coverage `schemas` is `observed_only` when every source is an
  engine source (nothing inferred or declared), `partial` when only some
  are, else `not_exported`.

### Not recorded

The exporter writes `null` rather than inventing: run `job` and
`partition_key` (an engine run records `job`), task groups and owners, a
PreviewStore task's code and declared inputs and outputs, worker pools, labels and admission, attempt placement explanations, check
severity where the route did not retain the declaration, automation specs,
enabled state and due times, and evaluation instants. Lifecycle instants,
attempt errors and resources come from the
native lifecycle records when the store has them; the root's
`lifecycle_instants`, `worker_identity` and `resources` coverage codes say
whether it did. Backfills, observed lineage, archives and placement are
not exported yet, nor schema observations of a PreviewStore source; each
carries its own coverage code.

An attempt's `error` is `{class, message}`. `message` is `null` unless the
export was asked for failure messages (`--failure-messages`): a message can
quote row data, so by default only the class leaves the deployment. The
root's `failure_messages` coverage code is `not_exported` or `redacted`
(the stored redacted text, at most 1,024 bytes).

An asset task run on the execution engine (any task that declares assets,
in Python or YAML, under `rflow run` or `rflow materialize`) retains its authored keys, check names and
severities: its assets carry `key` (for example `sales:totals/by_region`),
and each `check_result` names the authored `check` and its `severity`
(`error` or `warn`); a failed `warn` check counts as `warned` in the asset
status and does not make it `check_failed`. Where a route retained no
declaration, `check` is the check's contract ID and `severity` is `null`.

## Versioning

`schema` carries the major version and `format.version` on the root the minor
(`2.3`; 2.1 added the invocation relation `consumers`, 2.2 the window's rules and counts and the run coverage `outside_window`, 2.3 the engine plan and value facts: task `code` location, `description`, the full `retry_policy`, declared `inputs`, `outputs` and `roles`, invocation `outputs` and run `job`, and the declared asset `description`, `owners`, `tags` and `declared`). The declared asset fields are optional additions made to 2.3 before the initial release, so they share its minor version. Engine asset materializations and check results (store format 212) fill the existing `materialization` and `check_result` relations with no new field, so they are additive to 2.3 too, as are observed schemas (store format 215: invocation output `schema`, materialization `metadata.rows`, the asset relation `schema_history` and the coverage code `observed_only`). Engine automations and run triggers (store format 216, AU-08: the automation fields and kinds listed above, evaluation `requested`, `explanation` and `run`, run trigger `key`, `scheduled_at`, `upstream` and `evaluation`) are optional additions to 2.3 as well. So are ordered streams and gate decisions (store format 217: the `streams` collection with its `stream` and `stream_unit` resources, invocation `order` and `gate_decisions`, and the coverage domain `streams`), and partitions (store format 217: dimension `revision` and `state` and the kinds `dynamic`, `time` and `multi`, run `partitions` and invocation `asset_inputs`), and capture (CAP-06: the `sources`, `consumers` and `lineage_imports` collections with their `source`, `source_poll`, `consumer`, `application`, `lineage_import`, `lineage_occurrence` and `lineage_claim` resources, materialization `consumers`, and the coverage domain `capture`). The 2.3 task `inputs` and `outputs` are declared objects; earlier exporters wrote them null. Minor versions are additive: new optional fields, resource types,
relations and derived bodies. Readers ignore unknown fields. Removing or
renaming a field, or changing an ID scheme, unit, enum meaning, the meaning
of null or the file layout, is a new major version. Readers refuse an
unknown major version and ask for a republish with a matching RustFlow
version.

## Validation

```sh
cd web/app
npm ci
node tools/validate.ts EXPORT_DIR --strict-reachability
```

This checks every reachable pack and body against the schema, the pack's
SHA-256, size and generation, and reports packs on disk that nothing
references. `node tools/fixture.ts demo DIR` writes a schema-valid
demonstration export with every optional resource; `node tools/fixture.ts
large DIR` writes the §10 scale export.
