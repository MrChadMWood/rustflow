# Structural columns

Structural columns let an asset declare **roles**: open, author-chosen names
that map to exact column names. A task parameter bound to the asset receives
an `AssetView` of those roles and may state which roles it uses for what. This
page records the adopted first phase: declare, check and deliver. The user
guide is [Declare asset roles](../runbooks/asset-roles.md).

The design review and its YAML addendum are kept with the development
evidence (`evidence/development/r32-structural-columns/`). Phases 2 and 3 of
that review (`task.bind` reuse of one function, declared column lineage,
OpenLineage export, schema checks) are not part of this phase.

## Model

- An asset structure is `key -> {role -> [column, ...]}`. Keys use the asset
  key grammar (`namespace:path[/part]`, at most 128 bytes). A role is an
  identifier; an asset has at most 32 roles. A role has 1 to 16 distinct
  columns; a column is 1 to 256 bytes without control characters.
- A binding is `task -> parameter -> {asset, uses, uses_origin}`. `uses` maps
  the clauses `match`, `filter`, `order`, `group`, `write` and `requires` to
  sorted, distinct role lists. `uses_origin` is `python` (stated in an
  `Annotated[AssetView, Uses(...)]` annotation, also when the binding is in
  YAML), `yaml` (stated only in the manifest) or `none`.
- The engine plan carries `structure: {assets, bindings}`, holding only the
  assets that some task binds. It is omitted when empty, so a plan without
  structure keeps its document and revision.
- A bound task's inputs digest gains a `bound` member with the asset key, its
  whole role map and the stated uses. Changing any role of a bound asset
  changes that task; another asset's roles do not. Roles declared in a Python
  module are part of that module's source, so editing them changes every task
  of the source; an assets file keeps a role edit scoped to the bound tasks.
- The engine delivers each bound parameter as an `AssetView`. A body lookup of
  an undeclared role raises `UndeclaredRole` and fails the attempt.

## Declaration places

An asset is declared exactly once per plan: in the Python module
(`asset(key, roles=...)`), in the manifest's top-level `assets:`, in one of its
fragments, or in an `--assets FILE` (`assets=` in Python). A repeat is
`DUPLICATE_ASSET_STRUCTURE` with both locations. Planning a YAML manifest reads
the implementation file's annotations without importing it.

## Checks

The SDK checks at authoring time at the author's line; the native plan
validation in `flow-engine` is the authority for plan check, submit and run.

| Code | Meaning |
| --- | --- |
| `INVALID_ASSET_STRUCTURE` | Malformed key, role or column, or a limit exceeded |
| `DUPLICATE_ASSET_STRUCTURE` | One asset declared in two places |
| `UNKNOWN_BOUND_ASSET` | A binding names an asset without declared roles |
| `MISSING_STRUCTURAL_ROLE` | A stated use names a role the asset does not declare |
| `CONFLICTING_USES` | Annotation and binding state different uses |
| `INVALID_ASSET_BINDING` | Malformed binding, or the parameter is also an input or resource |
| `STRUCTURE_ROUTE_SCOPE` | Roles in a plan that does not run on the execution engine |

## Display

`flow inspect` (and the run report) shows `assets`: each bound asset's roles
and its bindings with `uses_origin`, read from the stored plan. The engine
catalog shows the same on each asset as `structure`, once per deployment and
plan revision. The web app shows it on the asset's **Roles** tab: each role
with its columns and the bound parameters that use it, then every binding with
its uses and `uses_origin`. Finding the assets that declare a role, or the
roles a column fills, across the catalog (the reverse lookup) is not part of
this phase.

## Acceptance cases

| Case | Expected result |
| --- | --- |
| SC01 declared structure | A plan with roles runs on the engine on both stores; `inspect` shows the roles from the stored plan with every process stopped |
| SC02 missing role | A binding that uses an undeclared role is refused by `plan check` and by `submit` with `MISSING_STRUCTURAL_ROLE` at the author's line; nothing is admitted |
| SC03 untouched plans | A plan with no structure has the same revision digest before and after the change |
| SC04 body receives columns | The task reads its column names from the view on a second worker that shares no filesystem; calling the plain function with a hand-built view gives the same result |
| SC05 structure change and rerun | Changing any role of a bound asset recomputes the task and its dependants; changing another asset's roles reuses the parent's receipts |
| SC06 typing | A fixture module passes mypy; a binding with a wrong argument name or type fails mypy |
| SC07 one function, several assets | Two bindings of one function over assets with different column names run as two tasks with independent receipts, retries and holds |
| SC08 shared code, separate inputs | Editing the function recomputes both bindings; editing one asset's roles recomputes one |
| SC17 YAML parity | A YAML manifest and the equivalent Python module lower to the same `assets` and `bindings`; both run on the engine on both stores |
| SC18 inherited uses | YAML `bind:` on a callable annotated with `Uses` records those uses with origin `python`; nothing in the manifest restates them; `tasks.py` is not imported during `plan` |
| SC19 uses agreement | The same uses stated in YAML are accepted; different ones are refused with `CONFLICTING_USES` and both locations; uses in YAML for an unannotated callable are accepted with origin `yaml` |
| SC20 nothing declared | A bound task with no `Uses` anywhere plans and runs; no influence lineage exists; a body lookup of an undeclared role fails the attempt with the role and asset named |
| SC21 declared once | One asset key declared in two places of one plan (manifest and fragment, manifest and assets file, Python and assets file) is refused with both locations, before any store is opened |
| SC22 existing manifests | Every manifest of today's YAML lanes yields byte-identical lowered source, plan revision and resume pin |
| SC23 roles displayed | The roles and columns of each asset are shown in the stopped catalog and in `flow inspect` |

SC07 and SC08 need one function bound several times (`task.bind`), which
belongs to the next phase; they stay `NOT_RUN` here.
