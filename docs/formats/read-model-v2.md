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

`flow catalog export-workspace` (SQLite) and `export-workspace-postgres`
emit, for up to eight native sources of one workspace, each read in one
read-only snapshot, the collections below. A source is an execution-engine
deployment or an old-route store: `export-workspace` reads each SQLite file in
its format, and a PostgreSQL profile pins one deployment, found in the engine
schema `flow_native_v2` or the old schema `flow_native_v1`. Engine and
old-route deployments of one workspace share its namespace and mix in one
generation.

`flow catalog export-engine DIRECTORY (--db PATH ... | --postgres)` emits the
same generation from up to eight execution-engine (v2, format 200)
deployments only. One reader in `flow-store-api` (`read::snapshot`) reads runs,
invocations, edges, attempts, acceptances and output metadata with the same
statements on SQLite and PostgreSQL; only that source changed, so the web app
is unchanged. Engine invocation states map directly to the public statuses
(`waiting`, `ready`, `running`, `deferred`, `retry_waiting`, `succeeded`,
`failed`, `skipped`, `upstream_failed`, `cancelled`, `blocked` for `held`);
named DATA inputs between accepted successes are `verified` lineage edges
(`input_route` `ordinary_inputs`); CONTROL edges stay predecessors. The engine
does not record assets, partitions, checks, recovery holds or automations yet,
so those collections are empty.

| Collection | Resource and relations |
| --- | --- |
| `deployments` | `deployment`; relation `runs` (refs) |
| `runs` | `run` (status, trigger, revisions, `created_at`/`started_at`/`finished_at`, counts, `by_status`, `plan_budgets`); relations `invocations` (full invocation resources in revision and task order) and `attempts` |
| `tasks` | `task` (one per deployment and task name: definition digests, retry budget, counts); relation `attempts`, newest first |
| `workers` | `worker` (logical ID, runtime, host, capacity, registration, last activity); relation `attempts`, newest first |
| `assets` | `asset` (partitioning, producer, checks, `summary`); relations `materializations`, `coverage_records`, `partitions`, `check_results` |
| `materializations`, `coverage_records` | accepted outputs, with `version`, bytes and `accepted_at` |
| `check_results` | accepted check proposals against an exported materialization |
| `recovery_holds` | `recovery_hold` (open or resolved, every declared write in `scopes`, the release in `history`; an asset scope that names no exported asset keeps its native name in `asset_key`) |
| `automations`, `automation_evaluations` | registered schedules and fenced sensors with their evaluations; relation `evaluations` |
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
recorded beside the run's plan revision (stock plans on SQLite and
PostgreSQL), or null. A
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

### Not recorded

The exporter writes `null` rather than inventing: run `job` and
`partition_key`, task groups, owners, code, declared inputs and outputs,
worker pools, labels and admission, attempt placement explanations, check
severity where the route did not retain the declaration, automation specs,
enabled state and due times, and evaluation instants. Lifecycle instants,
attempt errors and resources come from the
native lifecycle records when the store has them; the root's
`lifecycle_instants`, `worker_identity` and `resources` coverage codes say
whether it did. Backfills, schema observations, observed lineage, archives
and placement are not exported yet and carry their own coverage codes.

An attempt's `error` is `{class, message}`. `message` is `null` unless the
export was asked for failure messages (`--failure-messages`): a message can
quote row data, so by default only the class leaves the deployment. The
root's `failure_messages` coverage code is `not_exported` or `redacted`
(the stored redacted text, at most 1,024 bytes).

An asset task declared with `record_assets=True` (or YAML assets run with
`flow run` or `flow materialize`) retains its authored keys, check names and
severities: its assets carry `key` (for example `sales:totals/by_region`),
and each `check_result` names the authored `check` and its `severity`
(`error` or `warn`); a failed `warn` check counts as `warned` in the asset
status and does not make it `check_failed`. Where a route retained no
declaration, `check` is the check's contract ID and `severity` is `null`.

## Versioning

`schema` carries the major version and `format.version` on the root the minor
(`2.2`; 2.1 added the invocation relation `consumers`, 2.2 the window's rules and counts and the run coverage `outside_window`). Minor versions are additive: new optional fields, resource types,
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
