# `rustflow.read/1`: the export read model

**Status:** current. Machine-readable contract:
[`schemas/read/1/read-model.schema.json`](../../schemas/read/1/read-model.schema.json)
(JSON Schema 2020-12). The exporter's own summary is the "Export contract"
section of [`web/catalog/README.md`](../../web/catalog/README.md). The design
rationale is [`docs/development/web-app-design.md`](../development/web-app-design.md)
§6 and §15.

Every file of a published export is a body that a future live
`GET /v1/...` read API could return unchanged. Only the browser's source layer
(`web/app/src/source/static.ts`) knows the static file layout; a live
`HttpSource` would map the same calls onto HTTP routes.

## Files

- `catalog-v1.json` is the head: the `export` resource. It is replaced last,
  by rename, so a reader sees either the previous or the next generation.
- `generations/<generation>/root.json` is the same root, sealed.
- `generations/<generation>/pages/<sha256>.json` holds every other file,
  content-addressed. Each file is referenced as `{path, sha256, size}` and the
  reader refuses any file whose size or SHA-256 differs, or whose
  `generation` is not the pinned one.

## Envelope

Every file is `{schema: "rustflow.read/1", generation, kind, ...}`:

| `kind` | Body |
| --- | --- |
| `resource` | `data`: one resource |
| `page` | `data[]`, `page {number, size, count, total, next}`, plus `collection` (canonical listing) or `subject` (a ref) and `relation` |
| `derived` | `name`, `derived_from[]`, `data`, and `page` when paged |

`next` is an opaque cursor: statically a sealed content reference, live a
string. Page rows are resources, except relation pages that list refs.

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
  `complete_within_window`, `not_evaluated`, `not_claimed`, `not_proven`,
  ...). A domain that is not complete is shown as not evaluated, never as
  none.

Enumerations are open: readers render an unknown value as "Other: value".
Instants are RFC 3339 UTC strings named `*_at`; durations are integer
milliseconds named `*_ms` (decision D7).

## Resources

`flow catalog export-workspace` (SQLite) and `export-workspace-postgres`
emit, for up to eight native sources of one workspace, each read in one
read-only snapshot:

| Collection | Resource and relations |
| --- | --- |
| `deployments` | `deployment`; relation `runs` (refs) |
| `runs` | `run` (status, trigger, revisions, `created_at`/`started_at`/`finished_at`, counts, `by_status`); relations `invocations` (full invocation resources) and `attempts` |
| `invocations` | `invocation` (status, predecessors, accepted attempt, commit, outcome, instants, counts); relations `attempts`, `inputs`, `materializations` |
| `attempts` | `attempt` rows (every attempt, with its worker, lifecycle instants, queue wait, duration, error and resources when recorded) |
| `tasks` | `task` (one per deployment and task name: definition digests, retry budget, counts); relation `attempts` |
| `workers` | `worker` (logical ID, runtime, host, capacity, registration, last activity); relation `attempts` |
| `assets` | `asset` (partitioning, producer, checks, `summary`); relations `materializations`, `coverage_records`, `partitions`, `check_results` |
| `materializations`, `coverage_records` | accepted outputs, with `version`, bytes and `accepted_at` |
| `check_results` | accepted check proposals against an exported materialization |
| `recovery_holds` | `recovery_hold` (open or resolved, every declared write in `scopes`, the release in `history`; an asset scope that names no exported asset keeps its native name in `asset_key`) |
| `automations`, `automation_evaluations` | registered schedules and fenced sensors with their evaluations; relation `evaluations` |
| `lineage_edges` | execution DATA-input edges, retained predecessors, and task-to-asset materialization edges |

An empty relation is not a file: the resource's `counts` record zero and its
`links` omit the relation, which means known none.

Derived files: the `id_index` per collection, `search` (two-character prefix
shards over assets, tasks, exported runs (by whole run ID), workers and
automations), `facets` over assets,
`lineage` adjacency at task and asset grain, the rollups `asset_status`,
`task_daily`, `run_daily`, `worker_hourly` and `open_work`, and one
`asset_summary` per asset (1.1): the newest rows of each asset relation and
its status, so an asset page reads the index leaf, the asset and the summary.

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

Index keys are unique. A key is the native ID (the task of an invocation)
followed by `/`-joined qualifiers: `run/deployment`, `worker/deployment`,
`task/run/deployment/revision` for an invocation; assets and deployments use
their ID. Native keys never contain `/`, so every resource with one native ID
lies between `id` and `id + "/\uffff"`. When a collection has more than 64
leaves, the root lists `id_index_ranges` files (1.1) whose rows are the leaf
ranges, so a 100,000-run root stays small.

### Window and publication

Runs, invocations and attempts cover the window on the root (14 days before
the cut); a run whose creation is not recorded is always included. Assets,
materializations, holds, checks and automations are always complete.
`published_at` and `previous_generation` describe the publication. Files are
written into the staged generation, verified and synced before the head is
switched; a refused or interrupted export removes its unreferenced generation
and keeps the previous head.

### Not recorded

The exporter writes `null` rather than inventing: run `job` and
`partition_key`, task groups, owners, code, declared inputs and outputs,
worker pools, labels and admission, attempt placement explanations, check
severity, automation specs, enabled state and due times, and evaluation
instants. Lifecycle instants, attempt errors and resources come from the
native lifecycle records when the store has them; the root's
`lifecycle_instants`, `worker_identity` and `resources` coverage codes say
whether it did. Backfills, schema observations, observed lineage, archives
and placement are not exported yet and carry their own coverage codes.

## Versioning

`schema` carries the major version and `format.version` on the root the minor
(`1.1` adds asset summaries, two-level ID indexes and the fields marked
1.1 in the schema). Minor versions are additive: new optional fields, resource types,
relations and derived files. Readers ignore unknown fields. Removing or
renaming a field, or changing an ID scheme, unit, enum meaning or the meaning of
null, is a new major version. Readers refuse an unknown major version and ask
for a republish with a matching RustFlow version.

## Validation

```sh
cd web/app
npm ci
node tools/validate.ts EXPORT_DIR --strict-reachability
```

This checks every reachable file against the schema, its sealed size and
digest, and its generation, and reports files on disk that nothing references.
`node tools/fixture.ts demo DIR` writes a schema-valid demonstration export
with every optional resource; `node tools/fixture.ts large DIR` writes the
§10 scale export.
