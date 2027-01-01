# Browse catalogs

Export static catalogs of runs, assets and lineage that work with the engine stopped. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Browse several runs, partitions and lineage in one catalog

A plain `rflow run tasks.py --db runs.sqlite` runs on the execution engine, and
every such run, under its own run ID, is kept in that one database. Plans that
use a feature the engine does not run yet (assets and the others in the [current implementation](../reference/current-implementation.md))
keep their old route, whose database holds
one run under a reused run ID. To search runs, tasks and assets, inspect
partitions and follow lineage across several databases of either kind, publish
one workspace catalog from up to eight owner-private native SQLite databases of
the same workspace into a dedicated directory:

```sh
rflow catalog export-workspace "$SNAPSHOT" runs.sqlite week.sqlite chain.sqlite
```

The export is the versioned `rustflow.read/2` read model, served with the
RustFlow web app as its `index.html`: canonical paged collections, resources
and relations (deployments, runs with their invocations and attempts, tasks,
workers, assets, materializations, holds, checks, automations, lineage edges)
plus derived indexes, stored in content-addressed gzip packs. Each database is
read in one read-only snapshot; refs carry the deployment incarnation where a
native ID such as a stock run ID is only unique within one deployment, and
looking up one old run reads one index leaf and the run's pack. The contract, bounds and limitations are
in
the repository's `web/catalog/README.md` (section `export-a-multi-run-workspace-catalog`).
Each file is read in its own format: an execution-engine database through
the shared engine reader, any other through its old route's reader. Engine runs
show their status, every task's attempts and accepted outcome, named DATA
inputs as execution lineage, workers and declared asset roles, and the
engine deployment adds its materializations, partitions, check results,
recovery holds, automations and streams, and its sources, consumers and
imported lineage ([below](#see-sources-consumers-and-imported-lineage)).
PostgreSQL deployments use
`rflow catalog export-workspace-postgres "$SNAPSHOT" PROFILE [PROFILE ...]`, one
reader profile per deployment; a database where both engine and old-route runs
were made holds two deployments and takes two profiles
([PostgreSQL workspace catalog](postgres-preview.md#publish-every-run-of-several-databases-as-one-catalog)).

The engine's other readers work on one engine deployment, SQLite or
PostgreSQL. `rflow catalog export-engine` publishes the same read model from
engine deployments only; name a run with `--run-id` (`rflow runs list` lists
them):

```sh
mkdir "$SNAPSHOT" "$HISTORY"
rflow run tasks.py --db runs.sqlite --run-id etl           # or --postgres
rflow catalog export-engine "$SNAPSHOT" --db runs.sqlite    # or --postgres
rflow history export-engine "$HISTORY" --db runs.sqlite     # Parquet batches
rflow catalog openlineage-engine --db runs.sqlite --run-id etl > etl.openlineage.json
rflow inspect --run-id etl --attempts --db runs.sqlite
```

In a [project](../guides/automate/projects.md), name a target's deployment with `--target T`
(and `--project DIR` from outside the project) instead of `--db` or
`--postgres`, on these commands and on `rflow lineage emit`:

```sh
rflow catalog export-engine "$SNAPSHOT" --target prod
rflow history export-engine "$HISTORY" --target prod
rflow catalog openlineage-engine --target prod --run-id etl > etl.openlineage.json
rflow inspect --run-id etl --attempts --target prod
```

`history export-engine` resumes a batch whose acknowledgement was lost and
can run while engines commit; `rflow history compact-engine "$HISTORY" --db
runs.sqlite` packs acknowledged batches of a directory destination without
removing any file, and `rflow history read-engine "$HISTORY" --db runs.sqlite
[--generation G]` reads them at one pinned pack generation; OpenLineage events replay byte-identically.
An event larger than the export's 256 KiB limit is listed under `skipped` in
the reply instead of failing the export.

The OpenLineage export names jobs after the workflow, not the run: a plain
`rflow run tasks.py` reports the job `tasks` and, per task, `tasks.TASK`,
whose parent is the run; each output is the dataset `tasks/TASK/SLOT` with
the value's digest as its version. Every run of the workflow reports to the
same jobs and datasets under its own run IDs. The namespace
(`rflow://` and 32 hexadecimal digits, `namespace` in the reply) is derived
from the deployment, so two deployments, even two scratch databases, never
merge their jobs, and it stays the same when the deployment is activated
again. Each RustFlow facet says whether what it carries is declared,
supplied, accepted or observed. The identities and the facet table are in
the repository's `docs/formats/local-preview-native.md` (OpenLineage
identities and facets).

### What the datasets are

The export names two kinds of dataset, both from what the plan and the
store record:

- **Values** (`rflow-value://ID`, named `DAG/TASK/SLOT`): what a task
  returned, passed to the tasks that take it as an input. They exist inside
  RustFlow's store; no other tool writes them.
- **Assets** (`rflow://ID`, named by the asset key, such as
  `lake:orders`): an asset a task records (`assets=[...]`) is the output
  of that task's `COMPLETE` instead of its value, with the stored value's
  version and size, and an asset a task reads as a partition input or a
  consumer is an input. An asset whose declaration names its physical
  dataset ([Name the physical dataset](../guides/data/asset-roles.md#name-the-physical-dataset))
  is named by that namespace and name instead, with the asset key in a
  `symlinks` facet.

A `DatasetEvent` is emitted once per plan revision (in the `declared`
section) for each asset the plan's structure holds: every asset a task binds
(`bind=` or an `AssetView` parameter) and every asset a task produces that
declares a description, owners, tags or its dataset. A value, and an asset a
task produces without declaring any of these, has no `DatasetEvent`; it
appears only as an input or output of run and job events.

RustFlow does not observe what task code does. A task body that reads a
file, writes an S3 object or queries a database reports none of it: the
export shows the task's values and the assets the plan declares, not the
I/O inside the function. Declare the physical dataset on the asset to make
the export name what the task writes.

### See sources, consumers and imported lineage

An engine export has a **Capture** page with three tabs, read from the rows
the deployment already holds (nothing more is declared):

- **Sources**: each source a capturing task polls (`source("orders")`), its
  revision and cursor, and its polls newest first (batch, empty or reset;
  the run, the reported range and gap, the rows landed, and whether the
  reported schema changed). The schema history lists each reported schema
  with the poll that first reported it and its fields.
- **Consumers**: each consumer port (`ASSET.unconsumed()`), its generation
  and counts, and every version it was given: admitted, confirmed (with the
  operation and changed rows), skipped (by the operator) or void (the
  attempt failed). An asset page lists, for each materialization, the
  consumers given it.
- **Imported lineage**: each `lineage.imports` entry, its events with their
  exact text (up to 64 KiB each; a longer event shows its size, and
  `rflow lineage imports show --raw` returns it), and its claims: runs,
  jobs, datasets, edges and facets as the producer reported them. Imported
  events are observations: they never stand for a RustFlow run, attempt or
  materialization, and the import's location is not exported.

`rflow history export-engine` writes a capturing run's polls and a
consuming run's confirmed and skipped versions into its run manifest, and
`rflow catalog openlineage-engine` gives a consuming attempt's input
dataset the `rflow_consumed` facet listing the versions it was given. The
rows belong to the source and the consumer: a run removed by retention
leaves its polls and the versions it consumed in the catalog.
`rflow restore validate` reports a poll or a version whose materialization
or run is missing from the copy (a run retention removed is not a problem).

### See where each task's code is and what it produced

An engine export shows, on each task's page, where its function is (the
file relative to the source bundle the plan carries, the `def` line and the bundle's
digest), its docstring, its retry policy and the parameters and output
slots it declares. The run page names the run's job (the registered flow,
or the module of a plain `rflow run`), and each accepted attempt lists its
values by slot with their size, digest, codec and format. Nothing new is
declared: the export reads the plan and the output rows the store already
holds, and it works the same with the source file moved or deleted.

Only names, digests, sizes and line numbers are exported: never a value,
a parameter value, source text or a path on your machine. An old-route
database records none of these facts, so its tasks show them as not
exported. A run outside the export window keeps its status and counts but
not its attempts; re-export with a wider `--days` or `--runs-per-flow` to
see them.

### See what an asset declares about itself

An asset declared with a `description`, `owners` or `tags`
([Describe an asset](../guides/data/asset-roles.md#describe-an-asset)) shows them on its page:
the description under the title and in the **About** card, and the owners
(with their type) and tags in the **About** card, each marked **declared**
because they come from the plan as its author wrote them, not from anything
RustFlow observed. When several plan revisions declare the asset, the newest
revision that ran is shown. An asset declared without them shows them as not
recorded; nothing is inferred.

In the export they are the asset's `description`, `owners` and `tags`, and
its `declared` object, which names the deployment and plan revision and
keeps each owner's type and each tag's value. `rflow catalog
openlineage-engine` sends the same fields on the one OpenLineage
`DatasetEvent` of each such asset and plan revision (in its `declared`
section), as the standard `documentation`, `ownership` and `tags` dataset
facets beside an `rflow_asset` facet whose `level` is `declared`; a field
the asset does not declare is absent; the dataset is named by the asset key in the same
`rflow://ID` namespace as the deployment's jobs, or by its declared physical
dataset. A key-only tag is sent with
the value `true`.

### Choose whether failure messages leave the deployment

A failure message can quote the data that failed, such as
`ValueError: bad row {'ssn': '123-45-6789'}`; redaction removes recognized
secrets, not arbitrary row values. By default the catalog and OpenLineage
exports carry only the failure class: an attempt's `error` is
`{"class":"ValueError","message":null}` and a `FAIL` event's `errorMessage`
is `ValueError`. The catalog's coverage records this as
`failure_messages: "not_exported"`. To publish the redacted message (at most
1,024 bytes, cut with ` [truncated]`), opt in on the export:

```sh
rflow catalog export-workspace "$SNAPSHOT" runs.sqlite --failure-messages
rflow catalog export-engine "$SNAPSHOT" --db runs.sqlite --failure-messages
rflow catalog openlineage-engine --db runs.sqlite --run-id etl --failure-messages
```

`rflow catalog export-workspace-postgres` takes the same option. The catalog
then records `failure_messages: "redacted"`. `rflow inspect` reads the
deployment directly and always shows the message.
Commands and replies are in the repository's
`docs/formats/local-preview-native.md` (engine read verbs).

### Republish, window and keep generations

A catalog generation is named by its content: the cut of the selected
sources and the export options, not the time of the export. Exporting an
unchanged store again writes nothing and answers with the served
generation and `"unchanged": true`, so a scheduled export can run as often
as it likes. A worker that only registered and ran nothing is not evidence:
the catalog lists the workers of exported attempts, and `rflow workers list`
shows live registrations.

The window bounds the runs exported with their tasks and attempts. A run is
exported when it is one of its flow's newest `--runs-per-flow` runs
(default 200) or was created at most `--days` days (default 30, `0` for the
count rule only) before the newest instant the store records. The window is
stated in the catalog's root; a run outside it is still found by its ID,
with its status and the coverage "outside window", and is not reported
missing. `--keep-generations N` keeps the served generation and its
`N - 1` predecessors and removes older ones after the head has moved:

```sh
rflow catalog export-engine "$SNAPSHOT" --db runs.sqlite --runs-per-flow 20 --days 7 --keep-generations 2
```

`export-workspace` and `export-workspace-postgres` take the same options.
A stopped export leaves the previous head valid and
being served; the next export restages its partial generation and removes
generation directories that no head can serve. Without
`--keep-generations` no complete generation is removed.

### Publish from the deployment's workers

Declare a catalog destination in the project and apply it; the deployment's
workers then keep it current as the maintenance job `catalog.export`, with no
scheduled export of your own:

```yaml
destinations:
  site:
    kind: catalog
    location: ../site          # a local directory, relative to the project
generate:
  catalog:
    window: {runs-per-flow: 20, days: 7}
retention:
  catalog:
    keep-generations: 2
```

`rflow project apply` stores the destination with its absolute directory. Any
idle `rflow worker` holding the `catalog` role (the default roles hold it)
publishes the same generation `rflow catalog export-engine "$SITE" --db ...
--runs-per-flow 20 --days 7 --keep-generations 2` would, creating the
directory owner-private if it is missing (its parent must exist);
`generate.failure-text.export: message` adds the redacted failure messages.
It publishes only when that would change the destination: an unchanged
store gives no claim, no write and no new generation. A resident worker
looks at most once a minute; a worker that exits after its tasks (`rflow run`,
`--idle-exit`) publishes them before it exits. `rflow maintenance status`
shows the job, its last success and the last generation published
(`cursor`). A worker started with `--role tasks` or `--no-maintenance` never
publishes, and a project worker profile that lists `destinations` must name
every catalog destination for its workers to publish. Without a catalog
destination the job is never due.

### Follow a run's receipt lineage and impact

Open a run in the web app and select a task's accepted attempt in the
timeline (or open `#/runs/RUN?d=INCARNATION&task=TASK`). The **Task receipt
lineage and impact** card shows that receipt's accepted attempt, commit and
outcome digest, its supplied DATA inputs (**Upstream**: which task supplies
which parameter) and the receipts that read its outcome (**Downstream
(impact)**). **Follow** moves one hop to the receipt at the other end and
extends the exact task path, which is in the URL, so Back retraces it;
selecting another attempt in the timeline starts a new path. A path holds at
most 16 receipts.

Both ends of a followed edge must record the same edge with the commits of
their own receipts, and every read comes from the generation the tab opened.
A crossed or unknown path, a missing body or a body from another generation
is refused; the card never falls back to the current head or a live source.
Republishing turns the head over to a successor generation for new tabs
only; open tabs keep their pinned generation until reloaded.

The edges are the inputs the run bound to each task, between accepted
successes of the same run: not observed reads or proof that the code read
them. Control-only predecessors, equal outcomes and task names that differ
only in case are not edges. A task that a linked rerun reused has no receipt
of its own in that run; follow it with `rflow catalog upstream` in the run it
is bound from. `rflow catalog export-sqlite` reads old-route stores only and
refuses an execution-engine database with `CATALOG_ENGINE_SOURCE`, writing
nothing.

## Browse old-route stores with the engine stopped

The commands in this section read only old-route stores: a database made by
the frozen old-route commands (`rflow materialize`, `rflow runs approve` and
`work`, the `local-materialization-v1` and `local-preview-v1` runs) and the
separate [local OpenLineage journal](local-openlineage.md#replay-local-openlineage-segments).
They do not read an execution-engine deployment. For runs, assets and
materializations made by `rflow run`, `rflow worker` or a project target,
use `rflow catalog export-engine` or `export-workspace` (above); for
OpenLineage events an outside producer writes, declare `lineage.imports`
and read them on the Capture page
([See sources, consumers and imported lineage](#see-sources-consumers-and-imported-lineage)).

Use an owner-private native SQLite database and a dedicated, existing
catalog directory outside the database, artifact, and task source trees.
Select one retained run and up to four accepted native asset keys. Add the
optional observation selector to include one registered source from the
[local OpenLineage journal](local-openlineage.md#replay-local-openlineage-segments):

```sh
rflow catalog export-sqlite "$DB" "$SNAPSHOT" "$RUN" sales:Daily \
  --observation "$OBS_WORKSPACE" "$CATALOG_INTENT" "$SOURCE_INTENT"
```

The stock command opens the observation workspace with its installed profile
on the same local filesystem/SQLite boundary as ingestion. It does not open producer
files. Native and observation cuts are independent. **Observed endpoints**
shows attributed claims and their original times; identical labels do not
link observed endpoints to native assets. The page distinguishes the last
applied receipt from the latest diagnostic turn. A poison turn contributes
no edges, and a crossed selection leaves the prior generation in place.

Serve the dedicated directory over static HTTP after the command exits.
Both databases and the artifact store can be offline. Omit `--observation`
for a native-only generation.

### Include exact SQLite invocation and hold evidence

For a native run with at least one accepted task, select 1–64
distinct revision/task pairs in one `--invocations` section:

```sh
rflow catalog export-sqlite "$DB" "$SNAPSHOT" "$RUN" \
  --invocations "$REVISION/$TASK"
```

The run page shows the accepted receipt and unresolved hold independently
at that cut. An exact miss means no retained invocation matched the run,
revision and task together; points you did not select remain unknown.
A new export after a separate native resolution can show the same receipt
without a visible hold while an open view keeps its original generation.
The absence of a visible hold does not establish physical stop or external
settlement and does not authorize retry or resolution.

### Browse a dedicated PostgreSQL run with the engine stopped

From the stock Linux wheel, export one exact accepted native run and, for
`local-materialization-v1`, up to four selected accepted asset keys:

```sh
rflow catalog export-postgres "$OWNER_PROFILE" "$SNAPSHOT"
```

Use an absolute path to an owner-private profile file (mode `0600`) with
trusted, symlink-free parents. The profile pins the active deployment and
the complete selection:

```json
{
  "version": 1,
  "socket_dir": "/absolute/private/postgres-socket",
  "socket_owner_uid": 999,
  "port": 5432,
  "database": "catalog_db",
  "reader_role": "catalog_reader",
  "namespace": "EXACT_NATIVE_NAMESPACE",
  "deployment_incarnation": "EXACT_ACTIVE_INCARNATION",
  "run": "local-materialization-v1",
  "assets": ["sales:Daily"]
}
```

The database owner provisions a separate SELECT-only login through a
database- and role-specific Unix peer map. Give it `CONNECT`, native schema
`USAGE`, and only the `SELECT` grants needed by the selection. The repository's
`web/catalog/README.md` documents the socket modes and the grant sets for
run, materialization, and invocation reads. The export does not use
`RUSTFLOW_POSTGRES_DSN` or the execution role. Serve only the dedicated
output directory after the export exits; the source database and artifact
store can both be offline while browsing.

For a non-materialization run with at least one accepted task, the profile
can also select exact invocation triples under `invocations` (up to 64
distinct `{ "run": "...", "revision": "...", "task": "..." }` objects, all for
that run). The run page distinguishes the accepted receipt from the unresolved
hold at that cut. A new export after an independent native resolution can show
the same receipt with no visible hold; an open view stays on its original
generation while its published files remain available. The absence of a
visible hold does not establish physical stop or external settlement and
does not authorize retry or resolution.

### Publish one exact PostgreSQL DATA ancestry root

Use the same SELECT-only PostgreSQL catalog profile. Set `run` to
`local-preview-v1`, set `assets` to `[]`, and omit `invocations`,
`supplied_inputs` and `archive`. From the exact successful attempt returned
by `rflow catalog upstream`, pin its root and attempt:

```json
"ordinary_ancestry": {
  "run": "local-preview-v1",
  "revision": "sha256:EXACT_REVISION",
  "task": "EXACT_TASK",
  "attempt": "EXACT_ATTEMPT"
}
```

Use the ancestry SELECT grants listed in the repository's
`web/catalog/README.md` and publish with
`rflow catalog export-postgres "$OWNER_PROFILE" "$SNAPSHOT"`.
The selected run, accepted receipts, historical worker policies, any
classified retry prefix, and sealed inputs are verified in the same SQL snapshot. A compatible
worker replacement does not replace a previously accepted producer receipt.
Wrong pins, an absent proof, or inadequate or writable grants leave the
serving head unchanged.

On the stopped run page, **Supplied DATA ancestry** shows named arguments,
their upstream receipts and separate control-only predecessors. It does
not prove code read an argument. The browser needs only the sealed static
files; neither project source nor CAS access is required even at export.
This selection covers one configured local JSON root with supplied inputs
(including a successful accepted retry), or the exact successful consumer of
a stock unconfigured PostgreSQL named JSON graph with one or two scalar
consumers. The named edge shows the selected consumer's slot and original
producer receipt. A producer attempt cannot
select the named view.

For the exact stock JSON [selected rerun](rerun-details.md#recover-one-failed-named-slot-consumer),
point the profile at the **active target** database and pin its incarnation,
revision and fresh accepted attempt. Omit `receipt_origin_incarnation`. Grant
the linked-target SELECT permissions listed in `web/catalog/README.md`.
Publication opens only the target; parent SQL access and CAS are unnecessary.
The stopped page lists only the target attempt and separately shows the
retained parent producer, its selected slot and the original `input_read`
failure under the parent identity. The supplied-input evidence does not prove
an actual read or authorize a retry. Archive joins and general lineage are
outside this selection.

To publish the settled named rerun after [passive validation](recovery.md#passive-validation-of-linked-postgresql-json),
point the same profile at the inactive target or its validated copy. Put
`"inactive_linked": true` inside `ordinary_ancestry`, keep the original
target `deployment_incarnation`, and omit `receipt_origin_incarnation`.
Use the dedicated reader grants in `web/catalog/README.md`. The exporter
checks settled metadata with the parent and original target inaccessible
when reading a copy. The inactive source and copy share the same target
incarnation and receipt. The resulting view does not attest to prior backup
validation, object availability or actual reads.

For a [verified passive named JSON copy](recovery.md#passive-copy-of-settled-postgresql-named-json),
point the SELECT-only profile at the copy database. Set `deployment_incarnation`
to the fresh inactive copy's incarnation and add `"receipt_origin_incarnation":
"ORIGINAL_INCARNATION"` inside `ordinary_ancestry`, alongside the original run,
revision, consumer task and accepted attempt. Use the `source_incarnation`
reported by `recovery-copy` for the original incarnation. Keep `assets` empty
and omit other evidence selectors. The closed-copy verification needs the
additional SELECT grants described in `web/catalog/README.md`.

Use the same private profile to print the exact ancestry or publish it:

```sh
rflow catalog upstream --postgres-profile /private/catalog-copy.json TASK ATTEMPT
rflow catalog export-postgres /private/catalog-copy.json /srv/rustflow/catalog
```

Both commands recheck the copy's closed settled history and original slot
receipts in one read-only transaction. The original database, authoring files
and CAS can be offline. The snapshot header identifies the inactive copy; the
ancestry identifies the original receipt incarnation separately. A source that
has merely been deactivated, an active database or a different recovery route
cannot be read with these passive pins. This inspection grants no activation
or replay authority.

### Attach acknowledged batches to a PostgreSQL run catalog

For a run on an active, unlinked dedicated PostgreSQL deployment,
set `assets` to `[]`, omit `supplied_inputs`, and add this selection to the
same SELECT-only catalog profile. You can also include exact `invocations`
for that run using the read permissions above.

```json
"archive": {
  "root": "/srv/rustflow/pg-history",
  "batches": [
    {
      "batch_id": "sha256:EXACT_BATCH_ID",
      "manifest": {"path": "batch-EXACT_BATCH_ID.json", "sha256": "sha256:EXACT_MANIFEST_DIGEST", "size": 512}
    }
  ]
}
```

Select one to eight distinct batches. Use the exact IDs and pins from
[history ACK readback](local-history-packs.md#read-back-one-exact-postgresql-history-ack)
or retain the pin from the original successful export. Run `rflow catalog
export-postgres` as the trusted OS owner of the enrolled archive. Keep the
catalog profile on its separate SELECT-only SQL role; the history writer
profile and credentials are not inputs. Keep the archive and all profiles
outside the directory you serve. The repository's `web/catalog/README.md`
lists the additional read permissions.

In one SQL snapshot the exporter checks the archive binding, all acknowledged
manifest pins, every member against the selected run's accepted receipts,
and any exact invocation points. A receipt cannot appear in two selected
batches. The exporter verifies each exact manifest and its typed Parquet rows
locally before publishing and again before switching the serving head.
Crossed, mixed-run, duplicate, pending, missing, or damaged selections leave
the head unchanged.

The stopped catalog lists the manifest references under **Accepted archive
manifest references** and shows any exact invocation evidence on the run
page. It serves sealed manifest copies, with partial archive coverage and no
watermark or completeness claim. Repeating the same selection, even in a
different order, preserves the original pins in a new generation. Exact
invocation evidence records the time of each snapshot.

### Publish the supplied inputs of one exact PostgreSQL materialization

For the dedicated PostgreSQL three-task scalar chain, use the same owner
profile as `rflow catalog export-postgres`. Set `run` to
`local-materialization-v1`, list exactly one asset under `assets`, and add
the `id` and `commit` from the accepted `materialization` report:

```json
"supplied_inputs": {"materialization": "MATERIALIZATION_ID", "commit": "COMMIT"}
```

Omit `invocations`. The SELECT-only materialization grants also cover this
projection. The exporter checks the exact materialization and both named
input receipts in the same read-only snapshot as the accepted run. Source
and CAS can already be offline. Wrong pins or insufficient grants leave the
serving head unchanged. Omit `supplied_inputs` for asset browsing.

Expand **Supplied execution inputs** on the stopped asset page to see the
original task, argument, attempt and commit pins. The page shows supplied
inputs; it does not prove that code read them or establish asset-to-asset
lineage. This profile does not join archive or observation evidence.

### Publish the supplied inputs of one exact SQLite materialization

For the three-task scalar materialization chain, take `id` and `commit` from
the accepted `materialization` report (or `rflow inspect-materialization`).
Select the asset, materialization ID, and commit together:

```sh
rflow catalog export-sqlite "$DB" "$SNAPSHOT" local-materialization-v1 \
  --supplied-inputs "$ASSET" "$MATERIALIZATION_ID" "$COMMIT"
```

Export needs the private SQLite database. Source and CAS can already be
offline. The chosen asset, its required-output acceptance, and both named
input receipts are verified at one native read cut. A crossed or missing
selection refuses before switching the serving root. This selector accepts
one asset and is used on its own; omit positional assets and `--observation`.

In the stopped browser, select the asset and expand either row under
**Supplied execution inputs** to see the native task, argument, attempt
and commit pins. These rows describe supplied execution inputs. They do
not prove that user code read them or establish asset-to-asset links or
scheduling authority.

### Publish the same selection with acknowledged history

Enroll this materialization's SQLite database with the
[history profile](local-history.md#export-retained-sqlite-history). Export its run with
`rflow history export-next PROFILE --limit 64 --run local-materialization-v1`.
Retain the acknowledged batch IDs. In a mode-`0600` request for
`rflow catalog publish-managed PROFILE REQUEST`, use the `generation`
and `expected` fields, set `run` to `local-materialization-v1`, and list the
single asset under `assets`. Add the exact accepted materialization and commit:

```json
"supplied_inputs": {"materialization": "MATERIALIZATION_ID", "commit": "COMMIT"}
```

Set `batches` to a sorted list of 1–8 acknowledged same-run batch IDs
containing that commit. The managed publisher checks the exact supplied edges,
materialization, and ACKed outcomes in one native read snapshot. Omit
`observation`, `packed_layout`, and `--capture-pins` for this selection.

Retain the original request for exact replay against the enrolled database and
archive, even after a successor is served. `rflow history inspect-retention`
verifies the two consecutive roots, their pages, and archive references. For
stopped browsing, serve the sealed catalog tree: the browser verifies its
generation-local manifest copies before showing supplied inputs, without the
source, CAS, SQLite workspace, or original archive.
