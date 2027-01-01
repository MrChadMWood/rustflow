# Structural columns

Structural columns let an asset declare **roles**: open, author-chosen names
that map to exact column names. A task parameter bound to the asset receives
an `AssetView` of those roles and may state which roles it uses for what. This
page records the adopted first two phases: declare, check and deliver roles,
and reuse one function for several tasks (`task.bind`). The user guide is
[Declare asset roles](../runbooks/asset-roles.md).

The design review and its YAML addendum are kept with the development
evidence (`evidence/development/r32-structural-columns/`). Phase 3 of that
review (declared column lineage, OpenLineage export, schema checks) is not
part of these phases; the YAML addendum removed its cases SC09 to SC11.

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
  changes that task; another asset's roles do not. A Python declaration on its
  own lines (`name = asset(...)`, or a `Uses` alias) changes only the tasks
  whose code names it. A role edit in a YAML manifest, a fragment or an
  assets file changes only the bound tasks.
- The engine delivers each bound parameter as an `AssetView`. A body lookup of
  an undeclared role raises `UndeclaredRole` and fails the attempt.

## Declaration places

An asset is declared exactly once per plan: in the Python module
(`asset(key, roles=...)`), in the manifest's top-level `assets:`, in one of its
fragments, or in an `--assets FILE` (`assets=` in Python). A repeat is
`DUPLICATE_ASSET_STRUCTURE` with both locations. Planning a YAML manifest reads
the implementation file's annotations without importing it.

## Descriptive fields

A declaration may also carry an optional `description`, `owners` and `tags`
(R32-G07; [Describe an asset](../runbooks/asset-roles.md#describe-an-asset)).
They live beside the roles in the plan's `structure.assets` entry, are omitted
from the stored document when not declared (so a plan without them keeps its
revision) and are not task inputs: they never change a task's definition
digest and are not delivered in the view. The catalog and lineage export them
as declared ([read model](../formats/read-model-v2.md#declared-asset-fields)).

A declaration may also name the asset's physical dataset, `dataset:
{namespace, name}` (decision D8; [Name the physical
dataset](../runbooks/asset-roles.md#name-the-physical-dataset)): the
OpenLineage identity of the bucket and key, table or path the task writes,
which the task code does not otherwise state. It is stored like the
descriptive fields, so declaring or changing it is a new plan revision without
changing any task's definition digest. Lineage then names the asset by it,
with the asset key kept as a `symlinks` identifier, as the review's mapping
of native logical assets to physical OpenLineage identities asks
(`r3.2/OPENLINEAGE-TRANSFORMS.md`, `r3.2/REVISED-PLAN.md` on namespaced
identity and explicit aliases). Two assets of one plan cannot name the same
dataset (`INVALID_ASSET_METADATA`), so lineage never merges two assets into
one dataset; the namespaces `rflow://` and `rflow-value://` are RustFlow's own
and refused.

A plan's `structure.assets` holds every asset some task binds and every asset
some task produces (`assets=[...]`) that declares a description, owners, tags
or dataset; an asset neither bound nor produced does not enter the plan.

## Checks

The SDK checks at authoring time at the author's line; the native plan
validation in `flow-engine` is the authority for plan check, submit and run.

| Code | Meaning |
| --- | --- |
| `INVALID_ASSET_STRUCTURE` | Malformed key, role or column, or a limit exceeded |
| `INVALID_ASSET_METADATA` | Malformed `description`, `owners`, `tags` or `dataset`, naming the asset and key, or two assets naming one dataset |
| `DUPLICATE_ASSET_STRUCTURE` | One asset declared in two places |
| `UNKNOWN_BOUND_ASSET` | A binding names an asset without declared roles |
| `MISSING_STRUCTURAL_ROLE` | A stated use names a role the asset does not declare |
| `CONFLICTING_USES` | Annotation and binding state different uses |
| `INVALID_ASSET_BINDING` | Malformed binding, or the parameter is also an input or resource |
| `STRUCTURE_ROUTE_SCOPE` | Roles, bindings or a task backed by another task's function in a plan that does not run on the execution engine |

## Reuse one function

One function may back several tasks, each with its own bindings.

- Python: `name = function.bind(parameter=declaration, other=upstream.output)`
  is a task `name` that runs `function`. Each keyword names a parameter of
  the function; its value is an `asset(...)` declaration of the module or an
  upstream task's output. `function` must be decorated with `@task`; it runs
  only as its bindings, which take its decorator options and its `Uses`
  annotations. `name = task(...)(function)` does the same for a plain
  function with options of its own. The planner reads both forms statically.
  `bind` is typed with the function's `ParamSpec`, so a type checker checks
  argument names and types; it treats every required parameter as needing a
  value in `bind`.
- YAML: several producers may name one callable, `callable: tasks.f`. The
  lowered module keeps a producer named `f` as a decorator on `f`, and adds
  `name = task(...)(f)` at its end for each other producer. A manifest without
  a shared callable lowers to the same source as before.
- Wire and engine: a task carries `function` when it differs from the task
  name. Tasks of one function share the plan's code identity; each task's
  definition (`rustflow/python-task/v2` over code, module, task and function)
  is its own, and its bindings stay in its inputs digest. The plan's code
  (`python-plan/1`) records the function of each such task, and the engine
  worker imports that function. A plan without one keeps its plain code
  reference and revision.
- Linked reruns: an edit of the function changes every task it backs; an edit
  of one binding statement, or of the roles of an asset only that statement
  names, changes only that task. Dependants change as before. A task that now
  runs another function keeps nothing of its parent. In YAML, a task's code
  is its function and its own generated options (the decorator of a producer
  named like the function, or its `name = task(...)(f)` statement). The
  lowered module's manifest digest and import lines are not shared code,
  and neither are the generated options of a producer that is added or
  removed. So an edit of one producer's entry changes that task, a role edit
  changes the tasks that bind the asset, and a comment, `dag_id`, key order
  or fragment layout changes no task. No key of a version 1 manifest is
  shared by every task; shared code of the implementation file still is.
  The digest stays in the lowered module, so the plan revision and the
  resume pin still cover the exact manifest bytes, and an unchanged manifest
  lowers to the same source as before (SC22).

## Display

`rflow inspect` (and the run report) shows `assets`: each bound asset's roles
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
| SC23 roles displayed | The roles and columns of each asset are shown in the stopped catalog and in `rflow inspect` |

SC06 runs mypy where it is importable (`tools/tests/test_local_structure.py`,
`ReusePlan.test_bind_type_checks_with_mypy_when_available`) and is skipped
elsewhere. SC07 and SC08 run in `tools/tests/test_local_structure.py` and the
installed `structural_columns` journey on both stores.
