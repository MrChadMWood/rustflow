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

Emitted by `flow catalog export-workspace` and
`export-workspace-postgres` today: `export`, `deployment`, `run`,
`invocation`, `attempt`, `worker`, `asset`, `materialization`,
`lineage_edge`, and the derived `id_index`.

Defined in the schema as optional, for exporters that record them (the app
renders their absence explicitly): `task`, `partition`, `coverage` records
(completed-empty), `check_result`, `schema_observation`, `recovery_hold`,
`automation`, `automation_evaluation`, `backfill`, `observed_dataset_event`,
attempt lifecycle instants, queue wait, error class and message, placement
explanations, run job, trigger, status and instants, worker admission,
heartbeat, capacity and labels, and the derived `search`, `facets`,
`lineage` and rollups (`asset_status`, `task_daily`, `run_daily`,
`worker_hourly`, `open_work`).

Derived files are rebuildable views of canonical collections and never add
facts. When one is absent the app derives it in the browser from canonical
collections up to 5,000 rows, marked "derived in browser", or states that it is
unavailable.

## Versioning

`schema` carries the major version and `format.version` on the root the minor
(`1.0`). Minor versions are additive: new optional fields, resource types,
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
