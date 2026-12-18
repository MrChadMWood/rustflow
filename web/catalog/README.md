# Static catalog v1 (R32-M5-04 / M5-02)

[See screenshots of run discovery and retained capture evidence](../../docs/screenshots/README.md).

Open **Snapshot details** for the pinned generation, native cut, coverage and
independent observation progress. Collection shortcuts show index page counts.
Select a result to inspect it, then choose an evidence section and press **Go**.
**Results** returns to discovery; **Back to previous entity** retraces lineage.
On narrow screens the inspector follows the explorer in reading order.

Contributors: [design rationale and extension points](DESIGN.md).

## Find assets and runs

Choose **Assets** or **Runs**. The default **Exact ID or browse** mode looks
up one stable ID if entered, or lists the collection a page at a time if
left blank. Choose **ID prefix** to look for IDs starting with a nonempty,
case-sensitive prefix (for example `sales:` or `run:al`). This matches IDs,
not display labels, and does not support wildcards. Observed endpoints
retain exact lookup and browse only.

**Find** reads at most one index shard. **Previous page** and **Next page**
visit the shards that could contain that prefix in ID order, one per action.
The page count is the number of candidate shards, not a total match count;
a shard can span a prefix without containing a matching ID. No candidate
means no shard GET. Submit again to replace the search; neither pagination
nor opening a result reloads the pinned root. Results describe only the
published selection, with no live fallback.

## Export a multi-run workspace catalog

Stock local databases each hold one run, and every one reuses the same run ID
(`local-preview-v1`, `local-materialization-v1`). To search runs and assets,
inspect partitions and follow lineage across several of them, publish one
workspace catalog from up to eight owner-private native SQLite databases of the
same workspace:

```sh
mkdir snapshot
flow catalog export-workspace snapshot week.sqlite chain.sqlite dag.sqlite
python3 -m http.server 8000 --bind 127.0.0.1 --directory snapshot
```

Each source is read in **one read-only snapshot** and pinned in **Snapshot
details** by its deployment incarnation and SHA-256 read cut. The sources are
independent databases: the export claims no ordering or join between them. The
selected cut digests only the native evidence, so re-exporting unchanged
databases seals the same cut in a new generation. The export covers every
retained invocation and attempt, accepted or not, within the run window (14
days before the cut), and every asset, hold, check and automation. The native
reader bounds a source (2,097,152 invocations, attempts and outputs, 8,192
workers, 65,536 holds); a larger source refuses rather than truncates, as does
a duplicate or crossed source or a source from another workspace. Files stream
into the staged generation and the head switches only after every file is
verified and synced. A killed or refused export removes the generation it
staged and leaves the previous `catalog-v1.json` in place.

#### Export contract: `rustflow.read/1`

The workspace export is the versioned read model `rustflow.read/1`. Every file
is a body a future live `GET /v1/...` could return; the static file layout is
known only to the browser's source layer.

**Envelope.** Every file is a JSON object with `schema`
(`"rustflow.read/1"`), `generation` and `kind`:

- `kind: "resource"`: `data` is one resource.
- `kind: "page"`: `data` is a list and `page` is
  `{number, size, count, total, next}`. A collection page adds `collection`;
  a relation page adds `subject` (a ref) and `relation`. `next` is an opaque
  cursor (statically a sealed `{path, sha256, size}` reference) or null.
- `kind: "derived"`: rebuildable data with `name` and `derived_from`.

The head `catalog-v1.json` is the `export` resource: `format {name, version}`
(`1.1`), `namespace`, `captured_at`, `published_at`, `previous_generation`,
`window`, `cut {kind, digest, sources[]}`,
`coverage` codes, `collections` (each `{first, total}`) and `derived`. Each cut
source is `{deployment, backend, read_cut, captured_at, input_route, counts}`.

**Canonical versus derived.** Canonical data is the paged collections
(`deployments`, `runs`, `invocations`, `attempts`, `tasks`, `workers`,
`assets`, `materializations`, `coverage_records`, `check_results`,
`recovery_holds`, `automations`, `automation_evaluations`, `lineage_edges`, in
stable order, up to 500 records and about 192 KiB per page), point-read
resources and paged relations; [`docs/formats/read-model-v1.md`](../../docs/formats/read-model-v1.md)
lists them. `derived.id_index.<collection>` lists range files `{first, last,
ref}` whose rows are `{key, ref, resource}`. Keys are unique: the native ID
(an invocation's task) then `/`-joined qualifiers, for example
`local-preview-v1/<deployment>`; a lookup by native ID reads the ranges that
can hold keys starting with it. A collection with more than 64 leaves adds one
level of `id_index_ranges` files. Search shards, asset facets, lineage
adjacency, rollups and per-asset summaries are also derived. The index only
locates resource files; a server can replace it with a query. No graph layout
is exported.

**Identity and references.** IDs are the native public identities, unchanged
and opaque. Relationships are typed refs:

| Ref | Fields |
| --- | --- |
| deployment | `{type, id}` (incarnation) |
| run, attempt, worker | `{type, id, deployment}` |
| invocation | `{type, deployment, run, revision, task}` (the native invocation triple) |
| asset | `{type, id}`: the asset key, or the `asset_binding:sha256:...` ID when no human key was retained |

**Resources and records.**

| Type | Fields |
| --- | --- |
| `deployment` | `id`, `namespace`, `backend`, `links.runs` |
| `run` | `id`, `deployment`, `status`, `trigger`, `revisions`, instants, `coverage`, `counts`, `by_status`, `links.{invocations, attempts}` (members as full invocation resources) |
| `invocation` | `deployment`, `run`, `revision`, `task`, `status`, `epoch`, `predecessors`, `accepted_attempt`, `commit` and `outcome_digest` (null until accepted), `input_route`, instants, `counts`, `links.{attempts, inputs, materializations}` (an empty relation is omitted and counted zero) |
| `attempt` | `id`, `deployment`, `invocation`, `number` (1 = first), `status`, `accepted`, `worker` (ref), lifecycle instants, `queue_wait_ms`, `duration_ms`, `error`, `resources` (null when not recorded) |
| `worker` | `id` (worker incarnation), `deployment`, `links.attempts` |
| `asset` | `id`, `key` (or null), `partitioning` (`{dimensions[]}`, or null when unknown), `links.materializations` |
| `materialization` | `id`, `asset`, `partition_key` (native key, or null), `asset_binding`, `coordinate`, `commit`, `producer`, `attempt` |
| `lineage_edge` | `id` (`lineage_edge:sha256:...`), `deployment`, `from`, `from_commit`, `to`, `to_commit`, `layer`, `evidence` |

**Conventions.**

- Enumerations are snake_case. Invocation `status` is `succeeded`, `failed`,
  `running`, `blocked`, `cancelled`, `retry_waiting`, `deferred`,
  `upstream_failed`, `ready` or `waiting`. Attempt `status` uses the public
  lifecycle: `succeeded`, `failed` (including a failed attempt whose retry was
  scheduled), `unknown_effects` (lease expired before acceptance), `blocked`
  (held for recovery), `deferred` or `running`.
  Native table states never appear. `input_route` is `mapped_window_sink`,
  `materialization_dag`, `ordinary_inputs`, `retained_predecessors` or
  `not_retained`.
- Lineage `layer` is `execution` for a DATA binding retained with an accepted
  execution (`evidence {kind: "data_input", parameter}`) or `declared` for a
  retained predecessor whose DATA-or-ordering kind was not kept
  (`evidence {kind: "predecessor"}`). Neither proves a read.
- `partition_key` is the key the native store uses (for example
  `civil-day:1730592000`); the asset's `partitioning.dimensions[]` defines it
  (`{name: "civil_day", kind: "civil_day", calendar_contract}`). An empty list
  is an unpartitioned asset; null means the route kept no definition.
- Instants are RFC 3339 UTC with millisecond precision and an `_at` suffix;
  durations use `_ms`. Integers are JSON numbers.
- `null` means not known in this export; `[]` or a zero total means known to be
  none. `coverage` holds per-domain codes (`complete`, `not_evaluated`,
  `not_claimed`, `not_proven`); the browser writes the prose.

**Versioning.** `schema` carries the major version and the root `format.version`
the minor. Minor versions are additive (new optional fields, types, relations,
derived files); readers ignore unknown fields. Removing or renaming a field or
changing an ID scheme, unit, enum or meaning is a new major version. Readers
refuse an unknown major version ("republish with this RustFlow version"). The
browser validates the known fields of every file strictly, as well as its
generation, digest and size.

In the browser, choose a collection (runs, tasks for invocations, assets or
workers) and look up a key exactly or by prefix. **Inspect** on a ref moves
one hop; **Back to previous entity** retraces the path. Relations load one page
at a time. Looking up one old run reads one derived shard, its resource and
the first page of its invocations, never the whole export.

### From one PostgreSQL deployment

A dedicated PostgreSQL database holds the stock run, the materialization chain
or several operator-approved `approved:<name>` runs. Publish every accepted run
of up to eight such databases of one workspace as one catalog, each through an
owner-private SELECT-only Unix-socket reader profile like the one used by
`export-postgres` (`version`, `socket_dir`, `socket_owner_uid`, `port`,
`database`, `reader_role`, `namespace`, `deployment_incarnation`, nothing
else):

```sh
flow catalog export-workspace-postgres snapshot /abs/approved.json /abs/stock.json
```

All runs of one database are read in one `REPEATABLE READ` read-only
transaction that first checks the exact active deployment, so each source is
one consistent cut across its runs; the same source bounds apply. A
wrong incarnation, a role that cannot connect or a duplicate source refuses the
whole export and keeps the head. PostgreSQL retains each
task's predecessor list but not its parameter names, so its lineage edges are
`declared` with `predecessor` evidence and the source's `input_route` is
`retained_predecessors`. Accepted materializations use their native
`asset_binding:sha256:...` ID with `key` and `partitioning` null, because
this route keeps no human asset key.

Unaccepted work, recovery holds, checks and registered schedules are exported;
schemas, archives, backfills and observations are not evaluated in this view.
The view grants no scheduling, retry or release authority.

## Export accepted native SQLite metadata

The stock Linux wheel accepts an owner-private native SQLite database and a
dedicated, existing local directory outside the database, artifact and code trees.
Use the unregistered export command below or
[export an exact delivery cut](#export-a-capture-window-with-a-confirmed-delivery-and-a-recovery-hold).
A materialization run
created with the local SDK's `materialize` uses the run ID below:

```sh
mkdir snapshot
flow catalog export-sqlite run.sqlite snapshot local-materialization-v1 sales:Daily
python3 -m http.server 8000 --bind 127.0.0.1 --directory snapshot
```

Browse `http://127.0.0.1:8000/`. The export command exits; the browser does not
read the database, use artifact storage or require any RustFlow service. This
bounded source supports one exact run with at least one accepted task receipt,
at most 64 accepted tasks and 64 total attempts belonging to those tasks. For
the native local materialization route, optionally select up to four exact
unpartitioned asset keys with accepted materializations. A wrong or unaccepted
asset (including completed-empty) refuses; a run-only export can omit assets.
The run page describes accepted tasks, not the overall execution state. An
asset's `unpartitioned` row shows its exact accepted version and displays
Schema and Checks as **Unknown**. `None reported` for Checks is reserved for
an explicit empty list in the snapshot. No lineage, current availability, or
logical data change is inferred. Archive and observation coverage are unknown
by default. See [the dedicated PostgreSQL export](#export-accepted-native-postgresql-metadata-linux)
for its separate source provisioning.

### Export one exact native consumption point

On Linux, install the native `flow` from the **full exact RustFlow source
tree** in a separate operator prefix, using a prepared pinned toolchain and
locked offline Cargo inputs. The `rustflow-local-preview` wheel supports the
joined delivery export below; this standalone consumption-point selector
requires the source-built operator:

```sh
cargo install --offline --locked --debug --jobs 1 --path crates/flow-cli \
  --bin flow --root "$OPERATOR_INSTALL"
```

Use a fresh prefix. For a local archive rather than a trusted checkout, follow
the [offline install transcript](installed-consumption-fixture.md#reproduce-offline):
authenticate the matching archive before extracting it; record the installed
operator SHA-256 from that controlled build and check it before export.
The wheel hash authenticates the companion source, not a prebuilt catalog
operator. Refuse a mismatched binary; do not fall back to the stock wheel's
`flow` or replace a working prefix.

Keep the two prefixes distinct and invoke the native executable by absolute
path. This is a source-based local install, not a published Cargo crate or
portable native release package. The native CLI embeds the four exact
`web/catalog` frontend files; export stages them automatically, or checks
that any preinstalled files are byte-identical. The ordinary wheel bundles
the same frontend for the joined delivery command. There is no maintained,
redistributable native-operator/static-site package with target/library
compatibility guarantees; the local native package smoke is a separate
diagnostic and does not exercise this catalog route.

Use the installed exporter with a local operator-provisioned selection:

```sh
printf '%s  bin/flow\n' "$TRUSTED_OPERATOR_SHA256" |
  (cd "$OPERATOR_INSTALL" && sha256sum --strict --check -) || exit 1
mkdir snapshot
"$OPERATOR_INSTALL/bin/flow" catalog export-sqlite run.sqlite snapshot PRODUCER_RUN \
  --exact-consumption selection.json --json
python3 -m http.server 8000 --bind 127.0.0.1 --directory snapshot
```

Keep `selection.json` outside the served tree. The trust boundary is the
local operator: use a trusted native database and pins obtained from the
deployment and the original capture/consumer plan records you control, not
a download, browser request, or values guessed from display labels. The
exporter verifies the pins against retained native state; it does not
authenticate the person supplying them. There is no pin discovery, registry,
credential exchange, or `latest` lookup. If the original exact plan pins
are unavailable, use ordinary export without this evidence.

`selection.json` is a regular, non-symlink UTF-8 JSON file (at most 8 KiB).
Supply every field exactly once, with no other fields. All fields are
strings except the four integer fields noted below:

| Fields | Source and meaning |
| --- | --- |
| `format` | `rustflow.catalog-consumption-pins/1` |
| `workspace`, `incarnation`, `run` | Exact native deployment and producing run, which must match `PRODUCER_RUN`. |
| `source`, `source_revision_cut`, `after`, `limit` | Exact source ID and original integer revision/page bounds: `(after, source_revision_cut]`, with `0 <= after < source_revision_cut`, and `1 <= limit <= 32`. |
| `schema_digest`, `reader_digest`, `policy_digest` | Original SHA-256 pins (`sha256:` and 64 lowercase hex digits) for the input schema, its reader/normalizer contract, and the processing policy. Exactly one schema-to-reader pair is accepted. |
| `input_selection_digest` | SHA-256 identity from the original exact singleton capture plan, not a hash of this file or an artifact digest. |
| `producer_commit`, `materialization`, `binding`, `coordinate` | Producing acceptance commit and exact `materialization:sha256:…`, `asset_binding:sha256:…` and `asset_coordinate:sha256:…` IDs for its selected output. |
| `consumer`, `target`, `target_incarnation`, `generation` | Original consumption scope: logical consumer, target and target incarnation, and nonzero integer scope generation. Not URLs or credentials. |
| `consumer_run`, `consumer_revision`, `consumer_task`, `operation` | Exact consumer invocation and operation. The consumer run may differ from the producing run. |

This mode replaces, rather than combines with, asset, invocation, check,
archive or observation selections. The run and exact point are read in one
read-only SQLite transaction. The exporter reconstructs the original
selection digest even when there is no scoped confirmation. Malformed pins,
deployment/run/output mismatches, and source cuts or other pins inconsistent
with the pinned digest or a retained confirmation refuse before staging or
switching a generation.
`INVALID_CATALOG_CONSUMPTION_PINS` means the file or its fields are invalid;
`CATALOG_CONSUMPTION_BINDING` indicates a run, binding or coordinate mismatch;
`CATALOG_SELECTION_UNAVAILABLE` means the native selection could not be
reconstructed exactly or contradicted retained evidence.

Open the selected run to see **Exact consumption evidence**. **Confirmed**
means the exact linked consumer confirmation was retained in that native
snapshot. **Unknown** means the snapshot has no confirmation linked to that
exact input and scope; the selected invocation and operation remain caller
pins. It does not prove non-consumption or authorize retry.
Neither is an independent destination receipt read, current finality check
or permission to mutate. The exporter does not access destination or
artifact bytes, and the browser reads only the sealed GET-only generation.
The input source revision and the root's selected native cut digest are
different identities; neither is a global as-of query. Review the exported
metadata before sharing a snapshot; static hosting supplies no access control.
If separating export and hosting, copy the matching `index.html`,
`catalog.js`, `source.js`, and `catalog.css`, the published `catalog-v1.json`,
and the complete selected generation under `generations/`. Use the
[checked frontend install](#install-the-matching-frontend-outside-source)
to stage the four reader files. Preserve all
referenced relative paths and bytes. Do not serve the exporter, SQLite files,
pin file, publisher lock, or any other operator inputs. No RustFlow process
or wheel is needed on the static host.

#### Install the matching frontend outside source

Use the ordinary preview wheel and its companion exact Git source archive
from the [local preview builder](../../docs/development/local-preview-package.md).
Get the full source commit and the **expected wheel SHA-256** from your
trusted build record (or a locally controlled build at the time you produce
it). A digest supplied alongside an otherwise untrusted pair is not a trust
anchor. Complete the separate native export first; do not run the publisher
concurrently with staging. With immutable local artifacts, a trusted export
tree and a fresh staging path under an existing private parent:

```sh
python3 -I "$INSTALLER" --commit "$SOURCE_COMMIT" \
  --wheel "$WHEEL" --wheel-sha256 "$TRUSTED_WHEEL_SHA256" \
  --source-archive "$SOURCE_ARCHIVE" --export-dir "$SNAPSHOT" --out "$DETACHED"
```

`INSTALLER` is the absolute path to this directory's `install_frontend.py`
from trusted tooling. It runs from an unrelated working directory with
Python 3.11+ and its standard library; it does not install or run the wheel.
It verifies the wheel digest, checks the stock CPython 3.13/3.14 preview
provenance and exact source archive identity, then reads only the four
allowlisted frontend files without extracting the source tree. It checks their
bytes against the regular files in the native export. A mismatch refuses
before creating output; an existing destination is never reused or replaced.
Before a separate native source build, use the same command with
`--verify-source-only` in place of `--export-dir` and `--out` to check the
artifact pair without reading an export or writing anything.
Keep staging offline until it is complete; discard an incomplete fresh
directory after a local interruption.

This installs **only** the four static reader files, not the native exporter,
credentials, data, or any server. Copy the sealed generation and published
root as described above, preserving relative paths, before exposing the
detached tree on an ordinary read-only static host. The installer deliberately
does not select, validate, or switch a catalog generation. It proves
frontend-byte agreement, not the provenance of a native binary, the correctness
of snapshot metadata, or destination finality. The
[installed smoke](installed-consumption-fixture.md) covers the bounded
SQLite consumption view. The frontend installer is independent of the
publisher and does not install a native operator or serve a live endpoint.

### Export a capture window with a confirmed delivery and a recovery hold

On Linux, the stock wheel's `flow` joins three run-detail sections in one
read-only SQLite snapshot. Run the publisher as the deployment owner with the
owner-private native database and an existing dedicated output directory:

```sh
flow catalog export-capture run.sqlite snapshot CONSUMER_RUN \
  --pins /absolute/private/delivery.json
```

The command returns JSON with the generation, native cut and coverage. Use an
owner-private regular selection file outside the served tree (48 KiB maximum).
Start with the [capture-window pins](capture-point-fixture.md), set `format` to
`rustflow.catalog-capture-window-delivery-pins/1`, and set `run` to the native
consumer run. Keep the capture-window operands at the completed-empty source
revision. Add the `delivery` object:

| Field | Exact operand |
| --- | --- |
| `producer_run` | Native run of the selected capture receipts, including the empty poll. |
| `confirmation_commit` | Retained native acceptance commit for the confirmed delivery. |
| `confirmed`, `held` | Objects with `revision`, `task`, `operation`, `producer_commit` and `recipe`. Both invocations are in `CONSUMER_RUN`. Each `recipe` is the retained `ExactCaptureRequest::canonical_json()` **string**, including its own source cut and reader map. |
| `held_attempt`, `hold_generation` | Original unresolved native attempt and its positive integer reservation generation. |

For a confirmed consumer and a held consumer in distinct runs, use
`rustflow.catalog-cross-run-capture-window-delivery-pins/1` with the same
command and operands. `CONSUMER_RUN` and profile `run` identify the confirmed
consumer; the `confirmed` object still selects its exact revision, task and
operation. In `delivery`, retain `producer_run` for the original capture and
provide all three additional fields:

| Field | Exact operand |
| --- | --- |
| `empty_run` | Producer run of the pinned completed-empty receipt. |
| `held_producer_run` | Producer run of `held.producer_commit`. |
| `held_run` | Consumer run for the held invocation, distinct from `CONSUMER_RUN`. |

The original, empty and held producer run pins are checked against their
separate retained receipts. The ordinary invocation evidence remains
run-local. The cross-run page records the one explicitly selected scoped hold
in its own evidence section, together with the producer run pins. The
capture window, confirmed receipt, and hold all come from the same SQLite
transaction.

**Optional landing recency:** Add `"capture_recency": {"at_ms": 1797062400000,
"max_age_ms": 3600000}` to the owner-private cross-run profile above when using
`flow catalog export-capture` in a stock SQLite workspace matching the installed
wheel's format. Supply the
operator's chosen UTC Unix-millisecond cut and a positive maximum age in
milliseconds as JSON integers. This option measures the **original accepted
landing already pinned by the profile**. Its clock sample, receipt, confirmed
delivery, hold and later empty poll all come from the same native read. The
empty poll has no landing of its own and does not renew the older landing.

The sealed page shows the recorded cut, policy, acceptance clock, exclusive
deadline, and `unknown` (cut before acceptance), `fresh` (cut before deadline),
or `stale` (at or after deadline). The browser displays the stored verdict.
“Native freshness” in the catalog header still describes the age of the
exported read. Neither field establishes source event-time completeness or
current readiness. Missing or crossed evidence, invalid operands and deadline
overflow refuse before switching the serving head. Managed publication and
other pin formats do not take this option.

For an initial confirmed `sample-orders-v1` scheduled batch with v1 columns,
the cross-run profile can also include:

```json
"source_observation": {
  "snapshot": "/absolute/private/retained-orders.json",
  "snapshot_sha256": "sha256:<digest of the original sealed snapshot bytes>",
  "through": 1
},
"target_observation_db": "/absolute/private/owner-pair/target/orders.sqlite",
"transform_declaration": "/absolute/private/initial-orders-job-event.json"
```

The snapshot and `through` locate the initial source window for verification;
they do not supply its schema, lineage, or authority. The publisher checks
the bounded snapshot against the original native capture window, then checks
its projected rows byte-for-byte against the retained landing artifact under
the workspace's existing `cas` directory. The joined native read supplies
the producer Definition and the confirmed consumer's exact initial ordered
recipe binding and Definition. The sealed run detail reports a verified
source-to-landing projection, including distinct source schema, landing
schema, artifact and materialization identities. The landing JSON reports
integer values without copying the source's declared widths.

The optional `target_observation_db` is a read-only locator for retained
evidence. The owner-provisioned sensor's initial merge stores the observed
one-row orders table bytes and table DDL in the same SQLite transaction as
the order effect and receipt. The independently opened receipt service
checks the owner-associated target and verifies that the receipt commits to
the observation, the exact operation and selection, and the consumer
Definition. Publication compares the original destination receipt byte for
byte with the native confirmation and recomputes its observation commitment.
It reads the retained row rather than the current orders table. The detached
detail contains the target identity, table DDL digest, content version and
destination receipt digest; it does not carry the row bytes or database path.
This is an observation of that transaction's orders table. It supplies no
application authority or evidence of destination finality.

For `transform_declaration`, the root owner must have pinned the digest of
the exact canonical JobEvent in the sensor's provisioned pair manifest
before admission. The original destination receipt binds that independent
pin to the Definition, original selection, operation and observed target.
The optional locator supplies only bytes; it cannot add a pin to an
existing receipt. The bounded OpenLineage 2-0-2 profile accepts a `JobEvent`
for `rustflow.orders-merge/initial-load`, from `rustflow.orders-landing/orders`
to `rustflow.orders-target/orders`, with a `columnLineage` map from a
nonempty sorted subset of `order`, `quantity`, `seq` to the target `body`.
Use compact JSON with sorted object keys and no trailing whitespace. The
fixture `declared_job_event` in
[`local_merge_sparse_sequence.rs`](../../crates/flow-runtime/tests/fixtures/local_merge_sparse_sequence.rs)
shows the accepted envelope and facet. The event is displayed as
**reported**. It supplies no evidence of executed
SQL, row causality or finality. The declaration is **Unknown** without a
verified pin and locator. Legacy and held receipts cannot supply this pin.

Omit the target and declaration locators to leave target version and schema
**Unknown**. Omit all observation and declaration fields for the delivery-only
view. A receipt written without the
observation commitment cannot authenticate an earlier target version. A
requested proof is refused if evidence is unavailable or contradictory. The
mapped sensor test refuses the real later source snapshot, alternate source
bytes with identical landing rows, and the genuine correction's target row
under the initial receipt and equal target schema. A different valid
JobEvent with the same job and datasets is also refused. Those refusals
leave the active seal unchanged.
The detached browser verifies the observation against the native outcome digest
and refuses resealed substitutions of the held landing input, target version
or declaration.

The scheduled orders fixture exercises that profile against the owner-provisioned
ordered merge, launching both consumers through the bounded sensor wake.
Use the exact `local_merge_binding` test executable (`$fixture`),
the separately built `orders_merge_operator` (`$installed_merge`), and the
stock wheel's `flow-local` (`$installed_flow_local`). Choose a new absolute
path for `$detached` inside a private directory:

```sh
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" "$installed_merge" \
  --cross-run-sensor-static "$installed_flow_local" "$detached"
"$CATALOG_BROWSER_PYTHON" -B web/catalog/native_consumption_browser_test.py \
  --published-scheduled-sensor-merge "$detached/catalog"
```

The fixture confirms the first sensor-launched consumer and withholds the
successor's destination acknowledgment after its real apply. Read-only
`sensor-resolve` recovers the original admission and hold without advancing
the trigger or applying again. A fourth scheduled producer establishes an
explicit empty window at cut 4. The catalog joins that window, cut-3
confirmation of the original input, and the distinct held successor. The
launcher transfers only verified static files after native scratch and processes
are gone; Chromium verifies the exact scheduled-producer and sensor-trigger
consumer identities and the original source-to-landing projection over
GET-only HTTP.

With a receipt-bound target observation and one changed row, the run detail
also shows **Supplied asset-version lineage**. The input is the stock landing
asset binding and coordinate in the retained workspace, at the exact supplied
materialization. The output is the observed orders-table identity and version
in the confirmed destination scope. The native confirmation and historical
destination receipt bind this pair. Without that output evidence the edge is
**Unknown**. Pending or held deliveries and the separately reported JobEvent
do not contribute edges to this view.

To check namespace isolation, run the scheduled sensor fixture twice with
fresh output directories. Identical fixture rows produce equal output version
digests for two independent destinations. Use the current browser reader with
both detached catalogs:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/native_consumption_browser_test.py \
  --published-asset-edges "$first/catalog" "$second/catalog"
```

The test keeps both sealed publications unchanged. It checks the two exact
pairs over GET and refuses crossed asset or destination evidence in modified
copies.

To exercise recency on the same fixture, pass `--capture-recency-static
"$installed_flow" "$detached"` instead of `--cross-run-sensor-static` (use
the wheel's public `flow` console here). Browse with
`--published-capture-recency "$detached/catalog"`. The fixture checks the
fresh and expired boundaries, refusal without a head switch, and a browser
tab pinned to the preceding generation while a new tab sees the assessment.

For the stock Linux SQLite format-80 route with an accepted scheduled landing
check already bound to the ordered scope, use `--checked-ordered-static`
instead of `--cross-run-sensor-static`, then browse with
`--published-checked-ordered`. The same capture window may carry one
`bound_check`. It identifies the exact checked capture commit, materialization
and Result, the check contract, evaluator, accepted verdict, and the outcome,
report and scope-pin digests. No diagnostic report bytes or owner configuration
are published. A checked subject can be the original input or a different
version on the pending page. The browser identifies which was checked and
which was confirmed for delivery. The verdict describes that checked version
only; delivery has separate authorization and receipt evidence.

The publisher reads the binding, check receipt, capture window, confirmation
and hold in one native snapshot. A missing or crossed scope pin or accepted
check receipt refuses publication. An unchecked generation omits this field.
The detached fixture checks a `FAIL` on the pending version beside the separately
confirmed original delivery; it also refuses resealed check-subject and scope
substitutions over the same GET-only interface.
The same generation indexes the checked asset by its native binding. Its asset
detail exposes the exact checked coordinate, version, verdict, and **Source
schema digest** from the batch that owns that version. **Schema** remains
**Unknown** on this asset page. The run view retains independent delivery and
lineage evidence. When the check examined the pending version, the asset page
uses its batch, even if a sibling delivery is already confirmed.

The non-sensor cross-run control remains available with `--cross-run-static`
and `--published-scheduled-merge`. The separate `--ordered-sensor` run
exercises a zero-row original receipt reconciled after acknowledgment loss
and a successfully confirmed successor.

The confirmed delivery must link to the window's original materialization.
The held delivery must be for a distinct pending input in the same
consumption scope, present in the selected page. The export verifies both
reconstructed selection identities against retained native evidence. It does
not compare the full serialized writer recipe or its ordering boundary. A
completed-empty window at revision 5 can appear next to confirmation at
revision 4; replacing the delivery recipe's cut with 5 fails even if the input
bytes did not change.
This installed mode accepts only delivery pins. Bad or crossed pins refuse
before switching the root. The source-built
`catalog export-sqlite … --exact-capture-window-delivery FILE` uses the same
projection and publisher.

The browser shows the window and pending page, the exact native confirmation,
and the held invocation with no accepted receipt. The hold describes native
exclusion; the export does not contact the destination, evaluate a predecessor
decision, or establish whether the held delivery took effect. Serve only the
sealed root, its referenced generation and the four matching frontend files.
No RustFlow process, database, CAS, destination or selection file is needed on
the static host.

### Export stopped sealed JSON capture and inbox evidence

Use the existing read-only SQLite exporter with an owner-private pins file:

```sh
flow catalog export-capture DB STATIC_DIRECTORY CONFIRMED_CONSUMER_RUN --pins PROFILE
```

| Field | Exact operand |
| --- | --- |
| `format` | `rustflow.catalog-sealed-json-inbox-pins/1` |
| `workspace`, `incarnation`, `run` | Native deployment and the exact confirmed consumer run. |
| `confirmed` | The consumer's `revision`, `task`, `operation`, original `producer_commit`, and retained `recipe` string. The recipe selects one exact accepted sealed JSON landing at the completed-empty source cut. |
| `confirmation_commit` | The original native confirmation of that selection. |
| `empty_commit`, `empty_window` | The original completed-empty receipt commit and window at the recipe's source cut. |
| `pending` | A separate scope's `consumer`, `target`, `target_incarnation`, `generation`, `policy_digest`, `after`, `limit`, `readers` (schema/reader digest pairs), and exact pending-page `selection_digest`. Source and cut come from the confirmed recipe. |

The exporter reads all evidence in one SQLite snapshot. Schedule fields do
not belong in the pins file: the original batch and completed-empty rows
include an occurrence only when the native read verifies its original
schedule admission. Manual rows omit it. The catalog does not contact the
source or destination, observe an actual read, or grant replay authority.

#### Verify the sealed JSON catalog export

With the exact format-92 wheel, the installed sealed JSON fixtures can retain
one native snapshot just after the independent inbox confirms the older batch.
At that cut the ordered inbox still has that same batch pending after a
completed-empty capture. The wheel's `catalog export-sqlite --invocations`
exports the original batch, empty and consumer invocation receipts separately;
its `capture pending` reads the two destination scopes independently.

```sh
export RUSTFLOW_SEALED_JSON_STOPPED_FIXTURE="$(mktemp -d /tmp/opencode/sealed-json-stopped.XXXXXX)"
export RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW=/absolute/private/venv/bin/flow
export RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE=/absolute/private/venv/lib/python3.14/site-packages/flow_sdk/_bin/flow-local
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox -- \
  wheel_installed_sealed_json_capture_feeds_exact_inbox \
  wheel_installed_scheduled_sealed_json_capture_feeds_exact_inbox --ignored
cargo test --offline --locked -j1 -p flow-cli --bin flow -- \
  sealed_json_stopped_inbox_projection --ignored
"$CATALOG_BROWSER_PYTHON" -B web/catalog/sealed_json_inbox_browser_test.py \
  "$RUSTFLOW_SEALED_JSON_STOPPED_FIXTURE"
```

The source fixture checks the capture window, pending page and confirmation in
one read-only native transaction, with source, CAS and both inbox databases
absent. It proves the original schedule evaluation and request from the
retained admission for each scheduled receipt. It also checks that the manual
receipts have their original source-position identity. A supplied input for
the pending scope still has unknown consumption evidence.

The detached browser fixture serves only the hash-checked roots, pages and
frontend. Chromium checks the original scheduled identities, explicit empty
coverage, ordered backlog and the independent native confirmation. It refuses
crossed or altered occurrence evidence even when the page references have
been resealed. The source fixture also checks that crossed publication
selections preserve the serving head.

### Export independent ordered deliveries of the same source input

For the Linux SQLite ordered sensor route, an owner can select one unresolved
destination and one confirmed destination in a single `flow catalog
export-capture` publication. Both must have original ungated strict sensor
admissions for the same initial accepted batch, with the same source revision
cut and singleton materialization. The destinations, scopes, selected readers,
and operations must differ. Use the confirmed consumer's run for `CONSUMER_RUN`
and set the following fields in the owner-private profile:

| Field | Exact operand |
| --- | --- |
| `format` | `rustflow.catalog-independent-delivery-pins/1` |
| `workspace`, `incarnation`, `run` | Native deployment identity and confirmed consumer run. |
| `producer_run`, `held_run` | Original producer run and unresolved consumer run. |
| `confirmed`, `held` | Each has `revision`, `task`, `operation`, `producer_commit`, and `recipe` as above. Supply the two original exact recipe **strings**, one per destination. |
| `confirmation_commit` | Original accepted native confirmation commit in `run`. |
| `held_attempt`, `hold_generation` | Original unresolved native attempt and its positive integer reservation generation. |

The same profile works against a verified inactive copy that retained the exact
hold and confirmation. Supply the copy's database path and keep the original
incarnation, run, scope, attempt, and receipt pins. The original database, source
exports, CAS, and both destinations can be offline during publication.

The exporter verifies both recipes and admissions, the common producer receipt,
the exact native confirmation, and the unresolved scoped hold in one read-only
SQLite transaction. Missing or crossed evidence refuses publication without
switching the current root. In the browser, **Independent ordered deliveries**
shows the two selections, including their separate reader, scope and operation
identities, and the original hold or retained confirmation. The hold leaves
external effects unknown. Retained confirmation describes only the selected
input in its own destination scope; the publisher does not contact either
destination or establish independent destination finality. This selection does
not include a second input, a completed-empty or backlog page, checks,
lineage, or archive coverage.

The focused installed fixture uses the stock public capture backfill, two
independently provisioned consumer scopes, and a lost acknowledgement after
the first destination commits. It verifies both consumers' exact native
evidence, publishes after the destinations and CAS are taken offline, and
detaches only the sealed static members after all native processes have exited.
The browser test loads the predecessor, switches the served root, and verifies
that the open view still reads the sealed old pages while a fresh view sees the
paired evidence. Both views use only GETs.

```sh
cargo build --offline --locked -p flow-runtime --example orders_merge_operator
cargo test --offline --locked -p flow-runtime --test local_merge_binding --no-run
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles \
  "$fixture" "$sidecar" --two-ordered-consumers-static "$installed_flow" "$detached"
"$browser_python" -B web/catalog/independent_delivery_browser_test.py "$detached/catalog"
```

For the separate held-copy fixture, replace `--two-ordered-consumers-static`
with `--two-ordered-held-passive-static` and use a fresh detached output path.
It first verifies inactive copy and validation, then publishes from that copy
with the original custody unavailable to the publisher. Missing hold evidence
and crossed scope pins must preserve the serving head. Run the same browser
check with `--inactive-copy` on the new detached catalog. This variant serves
only the generation published from the verified copy.

Use the printed `local_merge_binding` executable, the built `orders_merge_operator`,
the absolute `flow` from a wheel installed from the same cut, a fresh absolute
detached output path, and Python with Playwright and Chromium.

### Read checks for one exact native version

For retained SQLite native materializations with known acceptance identities,
query a specific candidate evaluation commit without starting the engine:

```sh
flow catalog check-sqlite run.sqlite SUBJECT_COMMIT MATERIALIZATION_ID EVALUATION_COMMIT --json
```

`SUBJECT_COMMIT` is the producing acceptance commit; `MATERIALIZATION_ID` is
the exact `materialization:sha256:…` identity, not an asset name or artifact
digest. A version that does not belong to that commit is refused.
`EVALUATION_COMMIT` is the candidate check task's acceptance key. The read
returns the exact materialization/result pair and, if retained, the candidate's
accepted attempt with verdicts only on that pair. `checks: null` means no
accepted evaluation receipt was found for that key (which could be pending
or absent); `checks: []` means the receipt exists but has no matching verdict.
In particular, an evaluation of an older version does not apply to a later
one, even when their artifact bytes are identical.

`evaluation_materializations` accounts for the accepted bundle's output
references when it has matching verdicts, including a local text check's
diagnostic artifact. The point exposes those references as metadata. For a
stock scheduled batch it also verifies the original occurrence and landing
declaration and returns them as `stock_capture.producer` (the complete
receipt) and `stock_capture.asset`.

This is a point query, not evaluation discovery: it uses the existing
commit-key lookups and bounded native bundle validation, not a run, lake or
archive scan. It does not read artifact bytes or change a static generation.
Verdicts are native accepted check evidence, not check declarations, proof of
actual input consumption, observed lineage, or gate decisions.

Trusted Rust callers can use `PostgresTasks::read_catalog_version_check` for
the same evidence on PostgreSQL. It checks the exact active deployment and
reads the subject and evaluation in one read-only snapshot. It returns typed
native evidence; the CLI command above is SQLite-only.

### Export checks for one exact native version

On Linux, use the existing SQLite exporter with an explicit native asset
binding, coordinate, producing commit, materialization ID, and candidate
evaluation commit:

```sh
mkdir snapshot
flow catalog export-sqlite run.sqlite snapshot RUN \
  --exact-check ASSET_BINDING_ID ASSET_COORDINATE_ID SUBJECT_COMMIT MATERIALIZATION_ID EVALUATION_COMMIT --json
python3 -m http.server 8000 --bind 127.0.0.1 --directory snapshot
```

Use the exact `asset_binding:sha256:…` and `asset_coordinate:sha256:…`
identities from the native output, not a human asset key or partition name.
The asset index uses the binding ID and the **Partitions** row uses the
coordinate ID; the exporter does not infer a display name or unpartitioned
scope. This selects one output and one candidate evaluation instead of
named preview assets, invocation points, archive batches or observations.
These options cannot be combined with `--exact-check`.

The run, accepted subject and candidate evaluation are read in one
deployment-checked SQLite transaction. The selected subject must match the
producing commit, version, binding and coordinate and have an accepted
success in `RUN`. If the evaluation is accepted, its receipt must belong
to the same run. An incoherent selection refuses before writing any export
files. The view reports verdicts only for that materialization ID **and**
exact native result ID. An absent evaluation or an accepted evaluation
without a matching verdict shows **Unknown**, rather than borrowing
another version's verdict. This standalone selector carries no source-schema
attribution. The native cut digest binds the selected check
point (including an exact miss) and rendered asset detail; it is not a
global or historical as-of token.

The Linux test harness accepts two ordinary SQLite materializations with the
same asset, coordinate, binding and artifact bytes but distinct versions. It
submits a `PASS` for v1 and later a `FAIL` for v2 through native checked-output
acceptance. The real CLI exports selections with CAS disconnected, then
Chromium uses only GETs from static HTTP after the DB and all fixture
RustFlow processes are gone. Schema and lineage remain **Unknown**. The
export reads metadata only: it does not find a latest version or verdict,
read artifact data, or grant gate, execution, or recovery authority.

### Read recovery evidence for one exact native invocation

With the engine stopped, use a trusted native SQLite database whose deployment
is still active. Supply all three native control-plane keys:

```sh
flow catalog invocation-sqlite run.sqlite RUN REVISION TASK --json
```

This is an exact point read, not discovery by run, asset, declaration or
prefix. `found: false` means no invocation matched all three keys. A read
failure (including an inactive deployment or inconsistent point evidence)
is an error, not a miss. The dedicated local preview materialization route
is not supported by this read. `captured_at` is the capture time in Unix
seconds for a found invocation (otherwise `null`), not a snapshot token.

For a found invocation, interpret the two fields **independently**:

- `accepted` is either `null` or the exact accepted commit, outcome status
  and digest, namespace, original attempt incarnation, attempt ID and epoch.
  A failed outcome can be accepted while its recovery hold is still open.
- `recovery_hold` is either `null` (no unresolved hold visible at this read)
  or `kind: "scoped"` or `kind: "unscoped"`, with the exact attempt ID,
  epoch and native reason. A scoped hold adds its reservation generation,
  namespace and bounded `declared_write_scopes`. An unscoped hold reports
  uncertainty without a scoped write reservation. Epochs and reservation
  generations are decimal strings.

A later read after a trusted release can show `recovery_hold: null` with the
same accepted evidence. The point read does not report release history.
No visible hold is not proof that an operation stopped, settled, or can be
retried. Declared write scopes describe exclusion, not materialization,
actual external effects or asset coverage. The command reads no artifact
bytes, changes no native records, and grants no execution or recovery
authority. SQLite may use its usual WAL coordination sidecars. This command
does not change or populate the static catalog, and has no PostgreSQL CLI
route. Do not attach this command's output to an existing snapshot: its
separate point read is not evidence from that snapshot's native cut. An
attempt in the run summary is not a receipt or a hold.

The focused fixture opens a disposable native database with the writer
closed for each read phase, checks the scoped fence alongside acceptance,
an unscoped cancellation hold, exact misses, and unchanged acceptance after
an independently recorded release. It uses no artifact store.

```sh
cargo test --offline --locked -j 1 -p flow-cli --bin flow -- \
  commands::catalog::invocation_detail::fixture::sqlite_engine_stopped_hold_and_acceptance --exact
```

### Include exact invocation evidence in the SQLite export

```sh
flow catalog export-sqlite run.sqlite snapshot RUN --invocations REVISION/TASK [REVISION/TASK ...]
```

The stock wheel accepts one `--invocations` section with 1–64 distinct
revision/task pairs for the named run. Each pair specifies an exact triple
with `RUN`; there are no wildcards or automatic discovery.
The existing requirement for at least one accepted receipt in the run still
applies, but individual points can be accepted, held, neither, or exact
misses. The special `local-materialization-v1` preview run is not eligible
for invocation points. Omitting the flag leaves invocation evidence unknown.

The export reads these points with the same typed validator as the point
command, in the SQLite transaction that captures the accepted run.
An optional `--observation` selection still captures a separate passive
journal cut; it does not link or change the native invocation points.
`--archive` remains source-native only. The source-built `flow` also accepts
`--invocations`, placed before any `--archive` or `--observation` section,
and reads any selected archive pins from the same native transaction.
The publisher binds the resulting triples, misses, receipts
and holds to the native selection digest and seals them inline in the run
page. Contradictory evidence or a detail page exceeding the existing byte
cap refuses the export, without replacing the root. A successor can show
the same receipt with no hold visible after release. An open view still
shows its original cut while its immutable generation files remain available.
The absence of a visible hold does not establish physical stop or external
settlement or authorize a retry. This option adds no release command,
release history, or retention authority.

### Publish a managed SQLite catalog

On Linux, first [export retained SQLite history](../../docs/runbooks/local-preview.md#export-retained-sqlite-history).
Use the same enrolled history profile and keep the `batch_id` from each
acknowledged manifest you want to publish.

Create a separate mode-`0600` request file at an absolute path:

```json
{
  "generation": "first",
  "expected": null,
  "run": "local-preview-v1",
  "assets": [],
  "batches": ["sha256:0000000000000000000000000000000000000000000000000000000000000000"]
}
```

Replace the example batch ID with your acknowledged batch ID. Select one to
eight distinct batch IDs in sorted order. Every event in each batch must
match an accepted receipt of the selected run; a batch spanning multiple
runs cannot be selected. Use `assets: []` for an ordinary run. An exact
materialization run can select up to four supported unpartitioned asset keys
in sorted order.

```sh
flow catalog publish-managed /srv/rustflow/history.json /srv/rustflow/first.json
```

The acknowledged response gives the generation and its `root` pin
(`path`, `sha256`, `size`). For a successor, choose a fresh generation ID
and set `expected` to that complete pin. Keep the original request:
`CATALOG_PUBLICATION_UNKNOWN` or a lost response can mean the head already
switched. Retry with the **original** request, including its original
expected pin. A completed retry returns that generation's pin even if a
successor is now served. `CATALOG_MANAGED_REFUSED` reports refusal of this
call; it does not establish that an earlier call failed to publish.

Serve the enrolled destination over static HTTP. Include the bundled reader,
`catalog-v1.json` and `generations/`; exclude dotfiles. Keep the native
database, archive and control directory outside the document root. The
detached reader shows run details and exact manifest references after those
sources are offline. It does not serve Parquet files or assert archive
completeness. The publisher will not replace different reader bytes.

#### Browse supplied execution inputs for one materialization

The owner-managed form selects the same exact scalar chain with ACKed outcomes,
using [`publish-managed`](../../docs/runbooks/local-preview.md#publish-the-same-selection-with-acknowledged-history).
Run the installed `dependent_materialization_browser_test.py "$INSTALLED_FLOW"
--managed` to verify retained replay, a browser pinned across HEAD turnover,
and manifest-backed stopped GET-only inspection.

The stock `catalog export-sqlite` command accepts
`--supplied-inputs ASSET MATERIALIZATION_ID COMMIT` for one accepted SQLite
scalar-chain materialization. It seals two receipt-backed named inputs in the
existing asset detail page. The result remains browseable after the native
database, source and CAS are offline. A newer serving root never changes
the input receipts displayed by a reader already pinned to a generation.
The input rows identify tasks and attempts; they are not asset-to-asset links
or evidence that user code read a value.

Run the installed Chromium check with the same local environment used for
the other native browser checks:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/dependent_materialization_browser_test.py "$INSTALLED_FLOW"
```

#### Include a stock observation source in an ordinary managed generation

Add the [exact observation selector](../../docs/runbooks/local-preview.md#include-observed-lineage-in-a-managed-catalog-generation)
to the ordinary managed generation request. This uses the stock local
journal profile and the ordinary same-run ACKed archive selection. The
generation records the native cut and a separately acquired observation cut,
including its source registration, latest diagnostic and applied receipt.
The existing managed limit of 16 pages includes the observed index and
details. This selector does not combine with `--capture-pins`.

A registered retry verifies the original sealed root, pages and archive pins.
It does not take a new observation cut or move a successor head. Retention
inspection checks the observed pages as part of the same root proof without
opening the observation journal. Browse the sealed pages by GET after both
stores and the producer have stopped.

Run the exact installed-wheel regression on a private Btrfs `TMPDIR`:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/managed_native_browser_test.py \
  "$INSTALLED_FLOW" --observed
```

#### Publish a checked ordered delivery with its acknowledged history

For the stock Linux SQLite checked/ordered route, use the same
enrolled history profile and generation request above, plus the exact
[cross-run capture delivery pins](#export-a-capture-window-with-a-confirmed-delivery-and-a-recovery-hold):

```sh
flow catalog publish-managed /srv/rustflow/history.json /srv/rustflow/first.json \
  --capture-pins /srv/rustflow/delivery.json
```

Set `run` in the generation request to the confirmed consumer run named in
the delivery pins. Keep `assets` empty. The selected acknowledged batches
must belong to that run and include its exact confirmation commit. Use
[`flow history export-next … --run "$RUN"`](../../docs/runbooks/local-preview.md#export-retained-sqlite-history)
to reserve only that run's outcomes in a multi-run workspace. An existing
batch spanning runs cannot be split by the publisher.

The generation binds the archive manifests, capture window, confirmation,
successor hold and exact bound check using one native read cut. The check
verdict describes its checked version only, including when that version
differs from the confirmed input. Optional source and target observation
proofs use the same separately verified reads as `export-capture`. If
requested, their sources must be available on first publication; the
detached reader needs only the sealed static files.

Keep both original request files. The managed intent retains the digest of
the exact capture profile bytes. Replay uses those original bytes (including
whitespace) and the original expected-root pin, even after a successor.
An already registered intent can replay without rereading source snapshots
or a live hold; it still verifies the enrolled scope and the selected
archive. A refusal before intent registration can consume the requested
generation ID, as for ordinary managed publication.

The installed split-role fixture uses `--checked-ordered-archive-static`
in place of `--checked-ordered-static`. Browse the detached result with:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/native_consumption_browser_test.py \
  --published-checked-ordered-archive "$detached/catalog"
```

#### Publish one settled owner-PASS delivery

The stock Linux SQLite publisher can seal one initial ordered delivery or
its accepted correction when its admission required the deployment owner's
exact same-version PASS.
See the [ordered PASS request format](../../docs/runbooks/local-preview.md#publish-a-settled-owner-pass-delivery-for-stopped-inspection).

The native read verifies the confirmation and archive membership, the
owner-bound check and its exact subject, and the original sensor request and
evaluation in one read-only SQLite transaction. The browser shows the
retained confirmation alongside the PASS required for that admission. This
shape uses the selected historical admission revision, not the current
sensor cursor. It does not observe the live destination or select a
pending page or a completed-empty receipt; those labels do not imply absence.
A crossed proof cannot change the serving generation. Keep both original
request files for exact retry.

After publication, serve only the sealed generation and reader over static
HTTP. The database, capture source, destination and artifact store can be
offline. Exercise the mapped sidecar and the public wheel console with:

```sh
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" "$installed_merge" \
  --exact-pass-static "$INSTALLED_FLOW" "$detached"
"$CATALOG_BROWSER_PYTHON" -B web/catalog/native_consumption_browser_test.py \
  --published-exact-pass "$detached/catalog"
```

For the two-scope correction, run the same mapped fixture with
`--two-ordered-pass-correction-static` (or
`--two-ordered-fail-correction-static`) in place of `--exact-pass-static`.
Then browse the detached views with `--published-ordered-correction "$detached"`.
The fixture exports each confirmed run's real archive batch and reselects
the first delivery after the correction. With PASS, it also repeats each
destination's exact correction wake after both applications. Replay returns
the original admission and resolves to the same native and destination
receipts, with no additional apply or change to either destination. Missing
or FAIL correction evidence cannot produce a correction view.

### Opt in to acknowledged native history

Append `--archive ARCHIVE_DIR sha256:BATCH_ID [sha256:BATCH_ID ...]` after
the asset keys and before any `--observation` option. The directory must be
the trusted, append-only history root for this database. Select one to eight
distinct batch IDs known to the operator; the CLI does not list the archive
or infer a range from IDs, timestamps or file modification times.

In the same SQLite read transaction as native task/materialization selection,
the CLI reads each batch's SQL ACK and exact membership. A selected batch must
contain only receipts in the selected run, matching by commit, invocation,
attempt epoch, outcome status and digest, with no repeated member. Mixed-run
batches, reserved-only batches (even if their files already exist), and unknown
batches refuse. Coverage is **partial** even if the selected batches happen to
cover every accepted outcome visible for the run; there is no archive watermark.
The native selection digest also binds the selected batch IDs and manifest pins.

After the transaction, the exporter checks each manifest's exact size, hash
and decoded membership against the captured SQL pin. It verifies the referenced
Parquet object's size and hash in the archive, but it neither decodes nor copies
those rows. It stages only the exact manifest bytes at the v1 generation path;
the browser displays manifest references and does not download them or the
Parquet files. A missing, corrupt or mismatched object leaves the previous root
unchanged. No outcome is inserted a second time. This is not hot/cold history
querying or completeness proof.

This relies on the archive's existing no-reclamation contract: do not remove or
rewrite manifest, data or SQL membership while exporting or retaining catalog
generations. No compaction, retention leases, writer changes or new registry are
enabled. The optional observation cut still comes from a separate workspace read.

### Library reads and internal fixtures

The PostgreSQL library has a passive counterpart, not wired into the public
CLI: `PostgresTasks::read_accepted_catalog_run` takes a
caller-opened `Client`, the expected active deployment identity, an exact run
ID, and up to four named accepted preview assets. It returns the accepted-run
model with no archive selection. Accepted lookup uses the run prefix and exact commit ID;
attempt lookup uses the invocation key. Named materializations reuse the
existing native preview proof and must join to a selected successful receipt.
One read-only repeatable-read transaction binds the deployment and all of
these rows. Missing evidence and selections beyond 64 accepted tasks or 64
total attempts refuse, rather than truncate. Use an appropriately scoped
read role and caller-configured connection and statement timeouts. This does
not return artifact references or bytes, evaluate run health, or provide a
global cut, history watermark, or execution authority. No database schema or
writer is enabled by this entry point.

The separate library point reads (`PostgresTasks::read_catalog_invocation` and
`SqliteTaskStore::read_catalog_invocation`) take the exact native `(run,
revision, task)` and share the same result types. PostgreSQL checks the
caller's expected active deployment in a read-only repeatable-read transaction;
SQLite requires `open_read_only` and checks the loaded active deployment in
one WAL read snapshot. The snapshot binds the latest attempt, accepted receipt
(if any), and unresolved hold (if any). A scoped accepted failure can retain
both a receipt and a hold; an unscoped held or cancel-held attempt has native
uncertainty without declared write exclusion. A scoped hold includes the
native reason, reservation generation, and complete bounded write declaration
(up to 256 scopes). A missing invocation is distinct from a missing hold;
inconsistent point evidence refuses rather than appearing absent. The read
does not traverse prior attempts, validate resolution audit history, or cover
the special preview materialization route. Neither a declaration nor a hold
is asset coverage, and absence of a hold is not proof of settlement or
physical stop. These records do not grant current authority. Do not append
standalone point reads to any existing export.

The SQLite point test creates its own disposable WAL database:

```sh
cargo test --offline --locked -p flow-store --lib \
  native_task::catalog_read::tests::sqlite_exact_invocation_recovery_evidence -- --exact
```

With `CATALOG_PG_SOCKET` pointing at a dedicated disposable PostgreSQL
instance with a fresh `catalog_holds` database, exercise the point read with:

```sh
cargo test --offline --locked -p flow-store-postgres --lib \
  catalog_read::tests::catalog_postgres_exact_invocation_recovery_evidence \
  -- --ignored --exact
```

### Export exact SQLite capture-linked ancestry (Linux)

Follow the [capture-linked runbook](../../docs/runbooks/local-preview.md#publish-exact-ancestry-from-an-ordinary-sqlite-capture-linked-dag)
to select one accepted downstream attempt using `--ordinary-ancestry`.
The sealed `ordinary_ancestry` detail uses `target` edges for accepted task
results in the selected graph and `retained-parent` edges for its capture
alias. `parent.capture` identifies the original source cut and exact landing
version; the original receipt appears in `parent.nodes`. Only accepted target
attempts reached by the DATA traversal are listed. The browser validates the
typed ancestry and recomputes the SQLite native selection cut before rendering.
No source workspace, payload, or live service is needed.

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_capture_ancestry_browser_test.py "$PREVIEW_WHEEL"
```

To follow an exact supplied receipt into a retained generation, use
[`--retained-upstream`](../../docs/runbooks/local-preview.md#follow-a-supplied-input-into-an-exact-retained-publication).
The link in the ancestry detail pins one root and one input parameter.
The browser reads that root and its run index and detail only when followed.

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/retained_ancestry_browser_test.py "$PREVIEW_WHEEL"
```

### Browse exact SQLite task receipt lineage and impact (Linux)

For one settled, unconfigured ordinary SQLite DAG, pass the exact original
deployment incarnation and graph revision. A plain run export shows the
incarnation under `native.incarnation` and the exact accepted attempt IDs.
Use `flow catalog ordinary-upstream "$DB" "$TASK" "$ATTEMPT"` for the
revision (`ancestry.root.revision`).

```sh
mkdir -m 700 "$HTTP_ROOT/catalog"
flow catalog export-sqlite "$DB" "$HTTP_ROOT/catalog" local-preview-v1 \
  --receipt-lineage "$INCARNATION" "$REVISION"
python3 -m http.server --bind 127.0.0.1 --directory "$HTTP_ROOT" 8765
```

Open `/catalog/`, find the exact run `local-preview-v1`, and start at a task in
**Task receipt lineage and impact**. Labels are for display; pick by the exact
case-sensitive task key. Each hop resolves one immutable receipt page from
the directory in that run detail. The reader checks the generation, invocation,
attempt, commit and outcome pins, and requires the same parameter binding
at both ends of a followed edge. A missing page from the pinned generation
never falls back to the head or a live source.

The original native acceptance identifies each endpoint. A supplied binding
does not establish an actual code read, an observed transformation, or
scheduling authority. Control-only predecessors, equal outcomes, colliding
labels and same-named assets are not DATA edges. This view does not infer
asset-version lineage or aliases, join observed reports, follow linked or
configured graphs, or query archives. Export checks the original bindings and
attempts in one read-only snapshot, capped at 64 accepted receipts and 512
bindings, with the standard 64 KiB page cap. The browser limits a
single path to 16 receipts; select a new start to inspect a different path.
Only requested pages are fetched, using GET. No source, CAS or database is
needed on the static server.

```sh
python3 -B tests/installed/native_lineage_boundary.py "$INSTALLED_FLOW"
"$CATALOG_BROWSER_PYTHON" -B web/catalog/stopped_transitive_browser_test.py "$INSTALLED_FLOW"
```

The second selector checks the native export against six accepted receipts
and four supplied DATA pairs, then browses the files with the database,
source, and CAS offline. The fixture crosses control dependencies and
duplicates byte outputs and display labels without crossing the two DATA
paths. Run the browser selector without `INSTALLED_FLOW` for its synthetic
wire-only checks.

### Export exact SQLite named-output ancestry (Linux)

Use the stock Linux wheel with the original SQLite named pair or fanout, or
with the target of an exact stock JSON named-consumer selected rerun:

```sh
flow catalog export-sqlite "$DB" "$HTTP_ROOT/catalog" local-preview-v1 \
  --ordinary-ancestry "$REVISION" "$TASK" "$ATTEMPT"
```

Use the [exact pins from `ordinary-upstream`](../../docs/runbooks/local-preview.md#publish-one-exact-sqlite-named-output-consumers-ancestry).
The accepted run and named ancestry proof share a read-only SQLite snapshot.
The v1 run detail seals `ordinary_ancestry`, with `upstream_slot` on the one
named edge from the exact producer to the selected consumer. A linked view
uses the target's exact accepted receipt and lists only its attempt. The
validated link supplies the retained parent identity, producer receipt and
the original `input_read` failure. The browser checks this typed projection
against the target's selected native cut before displaying the three separate
receipts. Supplied data does not prove actual reads or authorize a retry. This
view has no joined asset, archive, observation or other invocation evidence.

On the settled active configured stock named JSON route, each selected
receipt additionally has a decimal `placement_revision`. The exporter
verifies each admission against that historical policy and worker registration;
the producer keeps its own revision after replacement. The view does not
establish worker liveness or permission to replay.

For settled inactive configured named JSON, append
`--inactive-placed-named-incarnation "$INCARNATION"` to the same exact
SQLite selector, using the original incarnation. The view shows the
same receipts and labels the target inactive. The metadata check is
independent of earlier backup validation and does not read artifact bytes.
One supported epoch-zero cancellation may coexist with a successful
selection; only accepted attempts are rendered.

With the exact wheel's Python version and prepared Playwright/Chromium:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL"
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --placed
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --inactive-placed
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --linked
```

The test exercises Python and YAML pairs and fanouts. It publishes each
consumer into a separate view, checks that crossed and missing evidence
cannot change the head, and browses the detached files using only GETs. The
linked cases export with the parent and CAS offline and start Chromium only
after taking the target offline too.

For the inactive same-incarnation named rerun, add
`--inactive-linked-incarnation "$INCARNATION"` to the exact SQLite selector.
Use the target's original incarnation, revision and attempt. The exporter
rechecks settled metadata; the view labels the target inactive and cannot
distinguish a copy from its inactive original. It does not attest to prior
backup validation or object availability.

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --inactive-linked
```

### Export accepted native PostgreSQL metadata (Linux)

```sh
flow catalog export-postgres "$OWNER_PROFILE" "$HTTP_ROOT/catalog"
```

Use the `flow` console from the stock Linux wheel and an existing trusted
destination directory dedicated to static export. The owner supplies an
absolute path to a private, regular, operator-owned JSON file (use mode `0600`,
with trusted, symlink-free parents, at most 32 KiB). The owner records the exact namespace
and active incarnation from the deployment's native status and uses the run
and asset keys from the accepted execution. This profile is the whole source
selection; the command takes no connection or selection overrides. For example:

```json
{
  "version": 1,
  "socket_dir": "/absolute/private/postgres-socket",
  "socket_owner_uid": 999,
  "port": 5432,
  "database": "catalog_static",
  "reader_role": "catalog_static_reader",
  "namespace": "EXACT_NATIVE_NAMESPACE",
  "deployment_incarnation": "EXACT_ACTIVE_INCARNATION",
  "run": "local-materialization-v1",
  "assets": ["sales:Daily"]
}
```

The database owner must provision the dedicated native database and a separate
login with `CONNECT`, native schema `USAGE` and only the `SELECT` grants needed
by the chosen read. Revoke inherited/public write or create privileges
(including database `TEMP`), avoid role memberships and ownership, and use a
database-and-role-specific `local ... peer map=...` HBA rule mapping the
operator's Unix identity to that login. Do not give the export operator the
database owner's credentials or data-directory access. The socket and its
symlink-free directory must belong to `socket_owner_uid`: modes `0700`/`0700`
for directory/socket, or `0750`/`0770` with the same dedicated group. The
directory must be under trusted root- or socket-owner-controlled parents.
There is no TCP, default host, DSN, password, or PostgreSQL environment default
in this command. Use explicit database and role names made of lowercase
ASCII letters, digits and underscores. The CLI checks the session's exact
database and role and refuses common elevated privileges; this does not
replace the owner's SQL grant and HBA review. The profile narrows this command, not what an independent
SQL client could query with the role. Keep the socket and profile under
trusted owner/operator custody and never place them in the published tree.

This path takes one exact accepted run (bounded to 64 accepted tasks and 64
total attempts). `assets` must be an explicit array; use `[]` for run-only
export or name up to four distinct unpartitioned preview materializations on
`local-materialization-v1`. For a run-only read, the adapter needs `SELECT`
on `deployment`, `acceptance`, `attempt` and `worker` in `flow_native_v1`.
The fixture's [grant list](../../crates/flow-cli/src/commands/catalog/postgres_fixture.rs)
shows the additional grants for the standalone materialization. A mismatched
or inactive deployment, invalid selector, missing run or
missing selected asset refuses before publication. The CLI closes the
read-only repeatable-read session before handing the result to the **same**
v1 projection, sealing and publication code used by the SQLite CLI. The
PostgreSQL-domain read-cut digest describes selected evidence, not a reusable
snapshot token or watermark. The default route is native-only; the explicit
archive selection below attaches up to eight exact batches. Observation joins and
managed/packed export are outside this route.
It covers dedicated local previews; shared, remote and production PostgreSQL
catalogs are outside this boundary. Serve only the output directory over
static HTTP. The database, CAS, task source and RustFlow processes can all
be offline while browsing.

#### Include exact invocation and hold evidence

For a run with at least one accepted receipt, optionally set `invocations`
in the same private profile. Use the full native keys from the run:

```json
{
  "run": "held-run",
  "assets": [],
  "invocations": [
    {"run": "held-run", "revision": "rev", "task": "publish"}
  ]
}
```

This fragment supplies the selection fields of the full profile above. The
array accepts up to 64 distinct exact triples, in any order. Every point must
name the profile's run. `local-materialization-v1` is ineligible for points.
Omit `invocations` or use `[]` to export without invocation evidence. The
fixture's [invocation grant list](../../crates/flow-cli/src/commands/catalog/postgres_fixture.rs)
adds only `SELECT` on the relations needed by the point read. Run-only access
does not suffice for a profile that selects points.

The native reader captures the accepted run and exact points together in one
read-only repeatable-read transaction. An exact miss is distinguished from
an unlisted point. The receipt and the unresolved hold are independent: a
failed outcome can have an accepted receipt and an unresolved scoped hold.
After a separate native resolution, a successor export can retain the exact
receipt with no hold visible. A pinned view retains the earlier evidence as
long as its immutable generation files are available. Hold declarations
describe exclusion; the snapshot grants no recovery, retry or execution
authority and does not establish external finality or physical stop. The
export does not show resolution history. Crossed points, inadequate grants,
inconsistent evidence and over-limit pages refuse before the head switches.

#### Include exact scalar materialization inputs

To browse one accepted `A → B → M` materialization, set `run` to
`local-materialization-v1`, choose exactly one asset in `assets`, and add
`"supplied_inputs": {"materialization": "MATERIALIZATION_ID", "commit": "COMMIT"}`
to the private profile. Omit `invocations`. The ordinary materialization
`SELECT` grants suffice. The run, materialization, and two named supplied
input receipts come from one read-only repeatable-read transaction. The
shared static asset page displays the original pins without deriving
reads, asset-to-asset lineage, or any archive or observation join.

#### Include one exact ordinary ancestry root

Use the [owner profile](../../docs/runbooks/local-preview.md#publish-one-exact-postgresql-ordinary-data-ancestry-root)
with one `ordinary_ancestry` object naming the exact run, revision, task and
attempt. The accepted run and the shared ordinary DATA verifier run in the
same read-only repeatable-read transaction. Each DATA receipt must match
that exact run snapshot. Eligible roots are a configured, unlinked local
JSON task with sealed inputs and at least one supplied input, or the exact
successful consumer of a stock unconfigured named JSON graph with one or two
scalar consumers. Successful
classified retries on the configured route verify the original audit and
placement policy for every epoch in the prefix. On the named route, the
verifier checks the sealed parameter and slot against the original accepted
producer receipt. No archive, assets or other exact points are included.
Settled active configured stock named JSON additionally verifies the selected
producer and consumer admissions and shows both historical placement revisions.
For its inactive, same-incarnation recovery view, add
`"inactive_placed_named": true` inside `ordinary_ancestry`; do not combine
it with `inactive_linked` or `receipt_origin_incarnation`. Grant the reviewed
SELECT-only login `SELECT ON ALL TABLES IN SCHEMA flow_native_v1` in that
dedicated database for the settled-history checks. The regular fresh-
incarnation passive named route remains separate.

Grant `SELECT` on `flow_native_v1` relations `deployment`, `invocation`,
`attempt`, `acceptance`, `worker`, `local_preview_v1`, `preview_object_plan`,
`preview_all_done`, `placement_head`, `placement_policy`, `outcome_outbox`, `ordinary_deferral`,
`declared_write`, `write_reservation`, `protected_key`, and `once_guard`
to the separate SELECT-only login, in addition to database `CONNECT` and
schema `USAGE`. Add `SELECT` on `source_capture` for the named route; the
named receipt verifier checks that it does not carry capture evidence.
Some relations are read to rule out ineligible routes. In particular, the
reader needs `SELECT` on `preview_all_done` even when it is empty: this
ancestry projection proves required-success control edges and refuses
tolerant joins.

The v1 run-detail page optionally carries `ordinary_ancestry`, using the
same `{deployment, root, nodes, edges}` projection as `ordinary-upstream`
on this route. For the active target of an exact stock named JSON consumer
rerun, pin the target's revision, incarnation and accepted attempt and omit
`receipt_origin_incarnation`. In addition to the configured ancestry grants
above, grant `SELECT` on `preview_rerun_link` and `deployment_incarnation`.
The target's accepted run must contain only the fresh target receipt and
attempt. Its validated link carries the distinct parent identity, producer
slot and original `input_read` failure. Export needs neither a parent SQL
connection nor CAS access. The v1 linked shape is the same as SQLite's; the
browser independently recomputes the selected native cut under the two
existing backend digest domains and requires an exact match.

For an inactive retained named-rerun target, add `"inactive_linked": true`
inside `ordinary_ancestry`, keep the target's original incarnation, and omit
`receipt_origin_incarnation`. Grant the reviewed reader `SELECT ON ALL TABLES
IN SCHEMA flow_native_v1` in that dedicated inactive database for the settled
history checks. This is the same inactive metadata view as SQLite, with the
PostgreSQL native digest. The original target and its copy have the same
incarnation and receipt. There is no activation or resume authority.

For a fresh inactive stock named JSON copy, the same profile
pins the current copy in `deployment_incarnation` and additionally pins
`ordinary_ancestry.receipt_origin_incarnation`. On the disposable dedicated
copy, grant the reviewed reader `SELECT ON ALL TABLES IN SCHEMA flow_native_v1`
so it can verify closed recovery history, including the absence of incompatible
route evidence. Use `CONNECT` and schema `USAGE` as usual; no writer privileges
or owner credentials. `ordinary-upstream --postgres-profile PROFILE TASK ATTEMPT`
accepts the same passive profile and exact attempt. Publication and direct reads
work with the original database, authoring files and CAS offline.

For that passive view the run detail additionally carries `receipt_origin`;
`deployment` still matches the native snapshot header. Both identities are
shown in the browser. The existing run detail seal and native selection digest
include it. The browser displays accepted DATA receipts, named slots when
present, and control-only predecessors, without inferring actual reads.

With the exact installed wheel's interpreter and prepared Playwright/Chromium:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_ancestry_browser_test.py "$PREVIEW_WHEEL"
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_ancestry_browser_test.py "$PREVIEW_WHEEL" --retry
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --postgres
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --postgres --placed
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --postgres --inactive-placed
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --postgres --linked
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --postgres --inactive-linked
"$CATALOG_BROWSER_PYTHON" -B web/catalog/ordinary_named_ancestry_browser_test.py "$PREVIEW_WHEEL" --postgres --passive-copy
```

#### Attach acknowledged native history batches

Follow the [owner runbook](../../docs/runbooks/local-preview.md#attach-acknowledged-batches-to-a-postgresql-run-catalog)
for the `archive` selection and original ACK pins. This selection is for
an active, unlinked dedicated PostgreSQL task preview with `assets: []`;
it can include exact invocation points with their additional SELECT grants.
Every member must match a receipt in the selected run, and receipt membership
must be disjoint across batches.

Use the trusted OS owner of the existing private archive. The exporter
opens the enrolled directory and keeps its guard through publication. It
uses the separate SELECT-only SQL login in the catalog profile and does not
open the history owner profile or use the SQL owner login. In addition to
the run-only grants, grant `SELECT` on `flow_native_v1.local_preview_v1`,
`history_local_archive`, `history_batch`, and `outcome_outbox`, and permit
`EXECUTE` on the built-in read-only `pg_catalog.pg_control_system()` on that
dedicated database. No writer role membership or lifecycle grants are
needed. This path does not delegate archive access across OS users.

One read-only repeatable-read snapshot checks the enrolled archive's
binding, active deployment, the exact committed batch pins and the selected
run's receipts and invocation points. Local verification uses the original
manifest bytes and matches the typed Parquet rows before staging and again
before the head switch. The existing static publisher copies only manifests into the
sealed generation; keep the archive and profiles outside the static
document root. A replay has a new generation with the same original manifest
pins; retain earlier generations for already-open views.

The writer binds the immediately previous archive-bearing root from the same
deployment and enrolled archive while holding the destination switch lock.
The link is sealed in the successor root, with no separate publication marker
to reconcile. Use
[`flow history inspect-retention-postgres`](../../docs/runbooks/local-preview.md#inspect-postgresql-archive-objects-after-a-catalog-switch)
with the head's profile to check both sets of selected objects and their live
ACKs in one SQL snapshot. With `--include-older`, the same inspector follows
one more sealed pin and reports `older` alongside the pair. The owner-side
`required_archive_objects` report names each original object and all
inspected roots that require it, including shared and older-only files.
It grants no removal authority, and the owner-side report is not served by
the browser. The browser verifies the generation-local manifest copies.

For a compact PostgreSQL generation, pack the exact originals with
[`flow history pack-postgres`](../../docs/runbooks/local-preview.md#pack-acknowledged-postgresql-history)
and add `archive.packed_layout` to the catalog export profile. Its selected
cut binds the archive enrollment, layout, exact ACKs, and typed packed
detail. The same `packed_history` run-detail protocol serves SQLite and
PostgreSQL; PostgreSQL also retains the exact predecessor pin. Original and
compact generations keep their separate immutable dependencies.

The [frozen ACK continuation](../../docs/runbooks/local-preview.md#compact-a-larger-frozen-ack-selection-over-multiple-pages)
can produce many independently inspectable packs. With the installed wheel
and prepared Chromium, exercise exact ACKs across pack boundaries and reopen
the original and compact views with PostgreSQL stopped:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/postgres_pack_pages_browser_test.py "$PREVIEW_WHEEL"
```

Run the archive-only installed and stopped-browser fixture with
`INSTALLED_FLOW=/absolute/path/to/flow CATALOG_BROWSER_PYTHON=/absolute/path/to/python
bash web/catalog/postgres_operator_fixture.sh --archive-only`.

#### Verify the installed PostgreSQL exports

To reproduce the materialization, supplied-input, invocation and archive journeys with
cached PostgreSQL 16.4 (Docker), Cargo inputs and prepared Playwright/Chromium:

```sh
# Set CATALOG_BROWSER_PYTHON if Playwright is not in python3.
# Optionally set PLAYWRIGHT_CHROMIUM_EXECUTABLE to the prepared Chromium binary.
INSTALLED_FLOW=/absolute/path/to/fresh-venv/bin/flow bash web/catalog/postgres_operator_fixture.sh
```

The script uses fresh databases, no external network or image pull, and a
private Unix socket. The wheel-installed console runs one materialization
and returns its exact accepted materialization ID and commit. The fixture
disconnects the CAS and deletes the task source before exporting with the
separate SELECT-only peer login. The test checks the grants and confirms that
an UPDATE is denied, then compares the CLI cut to the native reader. Wrong
incarnation, ungranted or writable role and crossed selection neither create a
generation at an empty destination nor change an existing root. After
PostgreSQL stops and is removed, Chromium loads a detached copy over plain
static HTTP, verifies the exact accepted attempt and materialization and
unknown lineage, and makes only GET requests for that generation. The fixture
maps writer and reader logins to the same OS UID for disposable setup only;
do not reuse its HBA setup on a real deployment.

For invocation evidence the fixture seeds one accepted failure with a scoped
hold and uses the installed exporter before and after a separate native
release. A role with only run-read grants can publish a run-only profile,
and is refused when that profile selects points. Wrong incarnation, missing
run, crossed point and insufficient grants keep the serving head unchanged.
After shutdown, detached Chromium replays the captured head switch. The
already-open view lazily reads its old hold, receipt and exact miss; a fresh
view reads the same receipt and no unresolved hold. Both only GET the pinned
generation's pages.

For supplied inputs, the fixture installs two scalar chains with identical
artifact bytes and different receipts. Source and CAS are disconnected
before export. Wrong asset, crossed ID or commit, and run-only grants
refuse without changing the head or creating a generation. Repeating an
exact selection gives the same native cut and preserves the original
generation. After PostgreSQL stops, detached Chromium reads both named
inputs from the original generation and the successor over GET-only HTTP.

For the archive selection, the installed history owner acknowledges two
batches for an ordinary run. A separate SELECT-only login publishes the
catalog and inspects retention across a switch to a single-batch selection.
The report verifies the predecessor-only archive objects too. A missing ACK,
missing or changed predecessor, or damaged predecessor-only bytes refuse
without moving the head. Mixed or crossed membership, pending ACK, a wrong
pin or archive locator, insufficient or owner grants, and missing or
damaged objects leave the head unchanged. With PostgreSQL and the archive
disconnected, Chromium reads the accepted run and verifies the exact
manifest copies selected by the original and successor generations using only
static GETs.

The `catalog_holds` test above commits an audited release from a second
session between reading the accepted run and its invocation points. The
original snapshot still returns the exact receipt and hold; the successor
returns the same receipt without that hold. Invalid selectors, a wrong
deployment and contradictory evidence refuse.

Focused PostgreSQL check (two disposable empty databases named
`catalog_tasks` and `catalog_assets` on an isolated 16.4 Unix-socket fixture,
plus an empty private CAS root on a supported local filesystem):

```sh
CATALOG_PG_SOCKET=/path/to/socket-dir CATALOG_PG_CAS=/path/to/private-cas \
  cargo test --offline --locked -p flow-store-postgres --lib \
  catalog_read::tests::catalog_postgres_pins_acceptance_and_reads_exact_materialization \
  -- --ignored --exact
```

The fixture makes native writes only to those disposable databases, checks
late acceptance exclusion through the real transaction boundary, and reads
the exact materialization with the CAS disconnected. Never aim it at an
existing deployment.

### Opt in to passive observation lineage

To include the passive lineage of one registered local observation source,
append the following to the stock `export-sqlite` command using the journal
from `flow observation init`:

```text
--observation OBS_WORKSPACE CATALOG_INTENT SOURCE_INTENT
```

Use the retained intents from `flow observation catalog` and
`flow observation register`. The stock exporter uses the same fixed Btrfs/SQLite
profile as the observation commands. The development CLI still supports the
explicit profile form for its existing fixtures:

```text
--observation OBS_WORKSPACE PROFILE CATALOG_INTENT SOURCE_INTENT --candidate-profile
```

The resulting generation carries **two independent source cuts**, not a
coherent database snapshot. The observation cut identifies the workspace,
incarnation and read sequence. The exact applied receipt, input cut and source
progress are distinct from the latest diagnostic turn, which might be poison.
Observation coverage is partial; no applied turn is shown as unknown rather
than a guessed watermark. An invalid source/capture aborts before root turnover.

Choose **Observed endpoints** to follow the captured upstream claims. Each
node uses a digest of the exact registered source scope plus endpoint kind,
namespace, name, field and run ID. Display labels do not define identity, there
are no native/observed edges or implicit aliases, and the browser does not
turn producer identifiers into links. The adapter uses the authenticated
allowlisted claim projection, not event input/output cross products or raw
facets. It refuses over 64 distinct endpoints, 128 occurrence-edge pairs,
64 pairs per endpoint, or the existing byte caps rather than truncating.

By default, this stopped view shows an observed `DIRECT` value edge
separately from `INDIRECT` edges to the dataset endpoint. The view labels
each edge with the event family, lineage evidence, reported relation,
event time and physical occurrence ID, and withholds SQL, facet bodies
and transformation subtypes.

#### Owner-selected stopped transform metadata (R32-W17)

The stock local SQLite export accepts `--transform-metadata PRIVATE_POLICY`
alongside exactly one `--observation` selection. This publishes a bounded
view of **one reviewed RunEvent and one target dataset**. Use a new,
owner-private `DIRECTORY` (mode `0700`) and keep the policy file outside
it (mode `0600`). The policy approves the exact retained event's selected
fields for that output; review them, including literals in SQL and branch
expressions, before authorizing the export. Serve this directory only to
its intended readers: ordinary static hosting grants read access to its
files. The output is one-shot, and ordinary export refuses to reuse it.

Use `flow observation lineage-snapshot OBS_WORKSPACE CATALOG_INTENT SOURCE_INTENT`
for `as_of_cut` and the six scope keys below. Use `flow observation intent
OBS_WORKSPACE TURN_INTENT` to review the applied receipt and match the
reported occurrence ID to its retained occurrence and payload digest.
An occurrence ID is the SHA-256 digest of the canonical JSON physical
tuple (source, immutable transport version, position), distinct from the
digest of the event's exact bytes. The policy is a closed JSON object:

```json
{
  "policy": "exact-observed-transform/1",
  "output": "/absolute/path/to/private-catalog",
  "as_of_cut": "<observation sequence>",
  "scope": {
    "workspace_id": "<workspace ID>",
    "incarnation": "<observation incarnation>",
    "catalog_intent": "<catalog intent>",
    "source_intent": "<source registration intent>",
    "source_id": "<registered source ID>",
    "source_registration_record_id": "<exact source registration record ID>"
  },
  "selection": {
    "turn_intent": "<applied turn intent>",
    "turn_record_id": "<applied turn record ID>",
    "occurrence": "sha256:<physical occurrence digest>",
    "payload_digest": "sha256:<exact raw event digest>",
    "target": ["warehouse", "target"]
  }
}
```

```sh
flow catalog export-sqlite DB DIRECTORY RUN \
  --observation OBS_WORKSPACE CATALOG_INTENT SOURCE_INTENT \
  --transform-metadata PRIVATE_POLICY
```

The exporter holds the observation snapshot, authenticates the selected
source's applied receipt chain, hashes the exact retained event range, and
reuses the OpenLineage interpreter. The requested cut must equal the held
cut; if the workspace has advanced, review a fresh selection. A crossed,
conflicted or missing witness, unsupported selected facet, or target
without an attributed dataset endpoint fails before publication. The
same dataset must appear once as an input and once as an output with
supported version facets, and the event must have a supported SQL facet.

Open the selected dataset under **Observed endpoints**. Its section shows
the receipt, cut, occurrence and payload digest; reported SQL and dialect
(if present); input/output target versions; and the event's effective
field relationships with reported subtypes such as `JOIN` and `FILTER`.
If present, the supported `rustflow_transform` facet contributes the
reported operation, capture method, complete match predicate, and ordered
branch conditions/actions/assignments. An event without that facet has no
branch summary. Unknown and raw facets, extra nested properties, locators
and raw events stay out of the export. The limit is a 4 KiB policy, one 16
KiB event and a 16 KiB metadata projection, with up to 32 effective
relationships, 16 subtype pairs per edge, eight branches and 16 assignments
per branch. The publisher refuses over-limit selections rather than
truncating. The browser reads the same digest-sealed static pages using GET
and displays all SQL and expressions as inert text. This evidence conveys
no execution grant or proof of row or branch outcomes.

With the stock wheel installed, Btrfs `TMPDIR`, and Playwright/Chromium
available, run:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/installed_observed_transform_browser_test.py "$INSTALLED_FLOW"
```

The fixture uses two standard JSONL RunEvents with the same edge claims,
one with an optional declared ordered MERGE summary. It replays the
original receipt with the producer offline, tests crossed and missing
provenance and policy refusals, and exports each occurrence separately
alongside a default withholding export. After removing the native and
observation stores, Chromium verifies the SQL, version and relationship
distinctions, the optional branch summary, and the displayed attribution
over GET. It refuses a resealed detail crossed to the other occurrence.
The `COMPLETE` events leave native admission and completion counts at
zero in the observation workspace.

The source uses one read-only transaction, pins the loaded active deployment
as its first read, then traverses the accepted run prefix and exact invocation
attempt keys. For named preview assets it reuses the existing materialization
proof within that same transaction and joins by the exact accepted commit. It
does not export result bytes or artifact locators or change any native records.

Use one exporter at a time. Each successful generation has new immutable
paths. The CLI syncs and reopens pages to verify their exact size, digest and
binding before replacing the root by same-filesystem rename. Readers may keep
using old generation files; the CLI never deletes or overwrites them. Before
rename a failure leaves the old root intact (unreferenced staged files can
remain). A directory-sync error after rename is an uncertain durable outcome:
inspect the root. Do not modify or clean the directory while it is served. Use
a fresh docroot if changing the frontend bytes. No remote publisher is included.

## Synthetic fixture

```sh
fixture=$(mktemp -d)
python3 -B web/catalog/fixture.py "$fixture"
python3 -m http.server 8000 --bind 127.0.0.1 --directory "$fixture"
```

Open `http://127.0.0.1:8000/`. Browse assets, find `run:alpha` by exact
ID, and follow its lineage through `mart:daily`, `stage:orders` and `raw:orders`.
On the run page, expand the entries under **Native invocation evidence**
(Tab to a summary, Enter or Space to expand). `rev:1 / publish` shows an
accepted failure **and** a scoped recovery hold. `rev:2 / publish` is a
different invocation with a successful receipt and no hold visible at
capture. `rev:2 / notify` shows unscoped uncertainty without acceptance;
`rev:2 / waiting` matched an invocation with neither record visible;
`rev:3 / publish` is an exact miss. None of these conveys release or retry
authority. An unlisted invocation is unknown. Expansion does not make a
network request.

Display names are not identity. This is a **synthetic fixture**, not a native
export. No RustFlow service, session, credential, mutation, or live fallback is
used. Browser verification requires Web Crypto (HTTPS or loopback HTTP). Serve
only a deliberate export on a trusted origin; a digest checks bytes against the
root, not the origin's authority or the truth of a claim. Source URL metadata
is text, never an active link. Static catalog access control, if needed, is a
deployment concern; never stage secrets, raw facets, object data or signed URLs.

## Narrow wire schema

All files are UTF-8 JSON. Fields below are required except where noted; do not
emit duplicate keys or extra fields. `null` means unknown/unavailable except
where explicitly defined for point evidence; it never means an empty set or
success. Strings displayed as metadata are nonblank and at most
2,048 UTF-16 code units. An ID is 1–160 characters from `[a-zA-Z0-9_.:/-]`, opaque
and identity-bearing (including its namespace); not a display label or URL.

- `catalog-v1.json` is the sole mutable pointer. Its fields are `format`
  (`rustflow.static-catalog/1`), `generation` (1–48 `[a-z0-9-]` characters,
  never reused), `mode` (`fixture` or `export`), `native`, `freshness`,
  `coverage`, `archives`, `indexes`, and `observation`.
  - `native`: `{workspace: ID, incarnation: ID, read_cut: string, cut_kind}`.
    For `sequence`, the cut is a canonical unsigned decimal 64-bit counter in
    that incarnation (synthetic in the fixture). `selected-native-sha256` is
    64 lowercase hex digits: the SHA-256 of the domain-tagged bounded selection
    (deployment, projected run including any exact invocation points and
    their capture time or the test-only consumption point, exact accepted
    receipt identities, named materialization identities, any selected
    archive pins, and the explicitly selected exact-check point and asset
    detail as applicable) taken under one native read transaction. It
    identifies these read results, not a global sequence, snapshot signature,
    resumable as-of token, or coverage claim about unselected state. Neither
    kind is a wall clock or an object modification sequence.
  - `freshness`: `{captured_at, stale_after_seconds}`. UTC Unix seconds
    `0..253402300799` for the snapshot capture, not the upload time.
    Threshold is a positive exact JSON integer or `null` (policy unknown).
    Age is reported at view open; this does not claim the snapshot is latest.
  - `coverage`: `{native, archive, observed, archive_watermark,
    observed_watermark, note}`. Each status is `complete`, `partial`, or
    `unknown`; completeness only means complete for the declared selection.
    `note` describes selection and known omissions. Watermarks are opaque
    native archive/ingestion identities or `null`, not event timestamps.
  - `archives`: at most 32 distinct exact manifest references. These are
    acceptance inputs pinned at capture, not inferred from a directory
    listing. The browser displays the refs and does not fetch them. Their
    contents and the identity of their data objects belong to M5-03.
  - Optional `postgres_archive_retention`: `{binding, run, previous}` for
    an archive-bearing dedicated PostgreSQL export. `binding` is the
    enrolled archive binding digest. `previous` is `null` or an exact
    `{path, sha256, size}` pin for the immediately replaced sealed root.
  - `observation`: `null` or `{scope, as_of_cut, applied_progress,
    latest_source_turn}`. Scope has `workspace_id`, `incarnation`,
    `catalog_intent`, `source_intent`, `source_id`, and
    `source_registration_record_id`. The read sequence is an unsigned decimal
    string. Nullable `applied_progress` contains `receipt`, `applied_input_cut`,
    and `progress` (`manifest_digest`, decimal `publication_sequence`, decimal
    `next_segment`, and boolean `closed`). Nullable `latest_source_turn` holds
    `receipt` and `status`, diagnostic only. Receipts hold `intent_id`,
    `record_id`, and decimal `committed_sequence`.
  - `indexes`: `{asset: [range], run: [range], observed: [range]}` with at most 32 ranges per
    kind. A range is `{first: ID, last: ID, ref}`; bounds are inclusive,
    distinct between ranges, and sorted in ASCII ID order. An exact lookup
    can select zero or one index page. For prefixes the browser compares the
    prefix against the bounds truncated to its length, using the same order.
    It verifies each selected shard against its original pin and full bounds
    before filtering rows by prefix. A miss is only a miss in this scope.
- A reference is `{path, sha256, size}`. SHA-256 is 64 lowercase hex digits,
  `size` is a positive exact JSON integer, and `path` must be the literal
  `generations/<generation>/<pages|manifests>/<sha256>.json` below the root.
  No query strings, URLs, escaped segments, or redirects. Size and digest
  cover exact representation bytes after HTTP content decoding. The root and
  each page are limited to 65,536 bytes; the browser only retrieves pages.
- Every page envelope is `{format, generation, type, kind, data}`.
  `format` and `generation` must match the root; `kind` is `asset`, `run`, or `observed`;
  `type` is `index` or `detail`. The reader also checks the requested ID or
  range; matching the generation alone is insufficient.
  - Index `data`: 1–64 strictly sorted `{id, label, detail: ref}` rows,
    matching range endpoints. Each entity appears once per collection.
  - Detail `data`: `{id, label, status, source_url, lineage, partitions}` for
    assets, replacing `partitions` with `attempts` for runs. Observed details
    use the asset shape with null partitions and source URL. `status` and
    `source_url` are text or `null`. Assets list up to 64 `{key, version,
    schema, checks}` objects, or `null`; `version`/`schema` are nullable
    text, `checks` is up to 32 text results or `null`. An exact checked
    capture row can also carry `source_schema`, a retained SHA-256 digest for
    the source batch owning that materialization. It uses native coordinate
    and materialization IDs and leaves `schema` null. Runs list up to 64
    `{id, status}` attempts (ID and text) or `null`. Empty lists mean no
    entries *in the declared scope*. This fixture has no deep detail paging.
    A run detail may also contain the versioned `invocation_evidence`
    member described below.
  - `lineage`: up to 64 upstream evidence entries or `null`. An entry is
    `{kind, source, evidence_id, at, confidence, mapping, target}`.
    Kind is `declared`, `supplied`, `execution`, `observed` or `attested`;
    `source` attributes the claim. `evidence_id`, `at` (source time), and
    `mapping` are nullable text. `confidence` is `reported`, `verified`,
    `unknown` or `conflicting` under that source's semantics. `target` is a
    namespaced asset ID, an observation-scoped endpoint ID, or `null`. Resolve
    it through the pinned index for that evidence collection, not a direct ref
    from edge to detail (which cannot represent cycles
    with content-addressed files). Keep incompatible claims
    separate and attributed. A supplied binding is not proof of a read;
    neither external observations nor catalog edges confer native authority.

One open view reads the root once. An action fetches at most one page, or
one index page and one detail page when following an edge. It verifies exact
bytes and page binding before rendering. It follows explicit
edges (not joins by label or input/output cross-products), up to a 16-entity
navigation path. No lake scan, arbitrary page URL fetch, background prefetch,
or auto-refresh. A broken referenced page is an error, not a request for
current data. The v1 caps bound this fixture, not a claim of general M5 scale.

### Native invocation evidence

The optional run-detail member is
`invocation_evidence: {format: "rustflow.catalog-invocation-evidence/1", points: [...]}`.
It is inline in the sealed run detail, not a new root, link or collection.
An omitted member is unknown; an explicit empty list means no exact
invocations selected. The synthetic fixture, opt-in SQLite exporter and
private PostgreSQL invocation fixture produce this projection. The managed
path does not.

- Up to 64 unique exact triples, each with the typed `invocation-sqlite`
  point shape `{invocation: {run, revision, task}, found, captured_at,
  accepted, recovery_hold}`. `run` must equal the detail ID; revision and
  task remain distinct even when one key or a display label repeats. Point
  keys, commit, attempt, namespace, incarnation and declared scope keys
  use native control-plane keys (1–128 ASCII letters, digits, `_`, `-`,
  `.`, `:`).
- `found: false` is an explicitly selected miss; the last three fields
  must be `null`. For `found: true`, `captured_at` is the root's native
  capture time; a null receipt or hold means no such record was visible at
  that cut, not that the task succeeded, stopped, settled, or can be retried.
- Receipt fields are `commit`, `status` (`succeeded` or `failed`),
  `outcome_digest` (`sha256:` plus lowercase hex), `namespace`,
  `attempt_incarnation`, `attempt` and `epoch`. The original attempt
  incarnation need not equal the capture incarnation. Hold fields are
  `kind`, `attempt`, `epoch` and typed `reason`. Scoped holds additionally
  include `reservation_generation`, `namespace`, and 1–256 distinct
  `declared_write_scopes` (`{kind: "resource", name}` or
  `{kind: "asset", asset, partition}` where a null partition covers the
  whole asset). Epochs and reservation generations are canonical positive
  signed-64-bit decimal strings. Both namespaces must match the pinned
  deployment namespace. Reason is `{kind: "prior_dispatch_unresolved"}`,
  `{kind: "cancelled_after_admission"}`, or `{kind: "accepted_failure", commit}`.
  Only an accepted-failure scoped hold can coexist with a receipt; it
  must match the failed receipt's commit, attempt and epoch.

Malformed or contradictory evidence fails the selected detail rather than
looking like a miss. This member does not expand the existing page byte cap or
attempt, asset, archive or observed coverage. Page hashing binds the bytes,
not whether a publisher actually captured them coherently.

## Exporter interface and blocker

`flow_inspect::catalog` defines the passive byte boundary: `member_reference`
for sealed bytes, `member_path` for generation-relative reference validation,
and `read_page` for size/hash/envelope verification over a supplied reader.
These functions do not open files or transactions. `source.js` implements
the view adapter and checks the v1 projection shape and selected identity.

Production adapter handoff (behavioral interface, not a new writer/service):

```text
open_catalog_snapshot(selection) -> PinnedCatalogRead
  native_cut() -> {workspace, incarnation, read_cut}
  capture_time() -> UTC seconds
  history() -> {coverage, watermarks, exact accepted manifest pins}
  index_page(kind, after_identity, limit) -> sorted projected entity rows
  detail(kind, identity) -> attributed bounded entity projection
  retain_history_for(generation) -> retention protection for exact pins
```

All reads must use the **same** native snapshot (or one immutable capture made
under it), including the accepted manifest set and ingestion high-water mark.
The paged projection must merge hot/archive by logical evidence identity at
that cut and never reopen latest per page. Observation ingestion sequence and
external event time are distinct. Selection/retention must account for archived
evidence required by old-run lookup; a missing required pin is a failure, not
permission to report complete or substitute a newer manifest. Projection caps
require a documented narrower selection or refusal, not silent truncation.

The exporter resolves each projected detail to an exact page reference, validates
the whole referenced graph and indexes, and makes all referenced pages and
manifest bytes durably readable before atomically updating `catalog-v1.json`.
The exact manifest bytes are staged at the generation's local manifest path;
this does not copy their data objects. Coordinate with the archive owner so
compaction/retention cannot expire pins between capture and durable protection,
or while the generation is promised readable. Use a bounded supported retention
window for already-open views and document when retirement is allowed. If the
handoff fails, leave the old root intact; hash paths are immutable. The fixture
uses a local root rename for demonstration, not a crash-safe publisher protocol.

The selected-native exporter, including its opt-in exact batch selection, does
not claim the full capture interface above.
Its native task DB does not yet expose a global cut covering ordinary accepted
tasks, archive membership and observation ingestion. The existing reservation
high-water mark cannot substitute for that cut. Separately, at `0e906608`,
SQLite `flow-store::workspace::Snapshot::open_root` reads
`last_sequence` inside a transaction it then commits. Its existing
`archive_workflow` (`archive_inventory.rs`) and `flow-inspect::archive` package
one ordinary workflow and optional bytes; that manifest is not the accepted
history/compaction inventory. `asset_impact.rs` exposes selected native direct
impact, not a merged catalog. PostgreSQL `flow-store-postgres::read_transaction`
provides a read-only repeatable-read transaction helper, not the above joined
projection. The existing `flow serve` browser and its capability session remain
unchanged. The unblock action is to expose cut-bound indexed catalog rows plus
the accepted archive pins/watermarks under the shared capture and retention
contract, then prove interrupted export, compaction/late ingestion and old-run
reads on real data. This fixture does not satisfy R32-H/P19/P20 or complete either
M5 task.

## Focused checks

- [Original owner-attested capture](../../docs/runbooks/local-preview.md#publish-the-original-attested-assessment-for-stopped-catalog-inspection):
  the managed SQLite exporter seals one original receipt and the existing passive
  event-time report as `attested_capture.event_time`, alongside the separate
  `attested_capture.acceptance_clock.accepted_ms` sample. The ordinary v1 run
  detail binds it to the one original attempt, deployment and ACKed batch.
  The browser checks the pinned assessment against the sealed time bounds
  without using the browser clock or reopening the owner holds. Exercise the
  exact wheel and then browse the detached files:

  ```sh
  "$WHEEL_PYTHON" -B tests/installed/incremental_capture.py "$WHEEL" \
    --attested-catalog-output "$PRIVATE_DIR/catalog"
  "$CATALOG_BROWSER_PYTHON" -B web/catalog/managed_native_browser_test.py \
    --attested-catalog "$PRIVATE_DIR/catalog"
  ```

  The installed test verifies publication after a later empty poll with the
  original source files and landing CAS offline. Crossed evidence, caller
  reports and missing or corrupt holds leave the published head unchanged.
  Only sealed files leave the temporary installed fixture; Chromium inspects
  the selected run via GET after the native workspace is gone.
- [Inactive owner-attested capture copy](../../docs/runbooks/local-preview.md#copy-the-attested-capture-for-stopped-inspection):
  the metadata-only SQLite exporter uses the same run detail with a verified
  inactive deployment. The installed fixture moves the original workspace and
  the copy's landing CAS offline before export; it verifies that crossed
  identity, holds, or archive evidence cannot replace the detached head.

  ```sh
  "$WHEEL_PYTHON" -B tests/installed/incremental_capture.py "$WHEEL" \
    --inactive-attested-catalog-output "$PRIVATE_DIR/catalog"
  "$CATALOG_BROWSER_PYTHON" -B web/catalog/managed_native_browser_test.py \
    --inactive-attested-catalog "$PRIVATE_DIR/catalog"
  ```

- [Installed exact-consumption inspection](installed-consumption-fixture.md)
  checks the separately installed native exporter and matching static files,
  with a stock-wheel refusal control and no native source on the HTTP side.
- [Stopped-service capture point](capture-point-fixture.md) checks a typed
  original batch, a later completed-empty poll without a landing, and a
  separately scoped bounded pending page in the normal GET-only frontend.
  The separately installed Linux native exporter accepts an owner-provisioned
  file with `catalog export-sqlite … --exact-capture-window FILE`. The stock
  wheel exposes the joined delivery selection above.
- The [detached reconciled-sensor fixture](reconciled-sensor-fixture.md) uses
  a private test-only owner handoff, not a CLI selector. It projects original
  capture, cross-run PASS, scoped no-op audit, independent pending scope and
  correction Unknown together, without selecting completed-empty evidence.
- For the exact consumption and joined delivery selectors, build the CLI and Linux fixture
  helper in a private target with `cargo build --offline --locked -j1 -p flow-cli
  --bin flow` and `cargo test --offline --locked -j1 -p flow-cli --bin flow --no-run`.
  Run `python3 -B web/catalog/native_consumption_browser_test.py PATH_TO_FLOW PATH_TO_FLOW_TEST_EXE`
  with prepared Playwright and Chromium. The fixture passes its original plan
  pins through the real CLI. The test recomputes four native cut digests
  and checks **Confirmed**, **Unknown** before acceptance and **Unknown** for a
  same-byte sibling after acceptance. The joined view pairs a completed-empty
  window at revision 3 with confirmed consumption at revision 2 and a
  separate scoped hold for the pending sibling. A valid earlier source cut containing
  the original input is rejected before and after confirmation. Incorrect
  scope bindings and malformed files leave both an empty and a published
  directory unchanged. The browser uses only pinned GETs after writer, CLI
  and helper exit and source removal, and rejects cross-generation bytes.
  Add `--cross-run` to that browser command to use distinct original, empty,
  held-producer and held-consumer runs. It checks crossed run and receipt
  pins, then tests that well-sealed pages cannot move the foreign hold into
  ordinary invocation evidence or substitute another confirmed consumer run.
- To check the installed ordered inbox on the same read path, set
  `RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE` and `RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW`
  to absolute paths to `flow-local` and `bin/flow` from the same verified stock
  wheel installation. Set `RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE_SHA256` and
  `RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW_SHA256` to the independently verified
  executable digests. Point `RUSTFLOW_TEST_NATIVE_CATALOG_STATIC_OUTPUT` at a
  new `catalog` directory inside an otherwise empty private parent.

  ```sh
  cargo test --offline --locked -p flow-cli --test local_capture_inbox \
    wheel_installed_ordered_capture_and_stopped_catalog -- --ignored --exact
  "$CATALOG_BROWSER_PYTHON" -B web/catalog/native_consumption_browser_test.py \
    --published-inbox "$RUSTFLOW_TEST_NATIVE_CATALOG_STATIC_OUTPUT"
  ```

  The fixture compares the exact accepted and held identities, durable bytes,
  and rejection behavior before detaching only sealed frontend files. The
  browser starts after fixture exit and checks the preserved empty poll,
  original confirmation, and distinct pending hold on one generation.
- `cargo test --offline --locked -j 1 -p flow-cli --bin flow -- commands::catalog::checked::exact_version_check_uses_only_the_selected_acceptance --exact`
  creates a private native SQLite fixture with two accepted versions of one
  asset, prepares and accepts a real evaluation of the older version, and
  queries exact evidence after closing the writer and removing artifact access.
- Build `flow` and its Linux fixture helper into the same private target with
  `cargo build --offline --locked -j 1 -p flow-cli --bin flow` and
  `cargo test --offline --locked -j 1 -p flow-cli --bin flow --no-run`.
  With prepared Playwright, run
  `PLAYWRIGHT_CHROMIUM_EXECUTABLE=/path/to/prepared/chromium python3 -B web/catalog/native_exact_check_browser_test.py PATH_TO_FLOW PATH_TO_FLOW_TEST_EXE`.
  The fixture checks exact cut digests and refusal of malformed, mismatched
  or cross-run selectors without creating files or changing a published
  generation. Chromium reads exact verdicts and Unknown controls over HTTP
  with no database, CAS, or RustFlow process.
- `CARGO_TARGET_DIR=/tmp/opencode/m504-static-catalog-target cargo test --offline --locked -j 2 -p flow-inspect catalog::tests`
- `PLAYWRIGHT_CHROMIUM_EXECUTABLE=/path/to/prepared/chromium python3 -B web/catalog/browser_test.py`
  (prepared Playwright). Uses Python's unmodified static request handler under
  a subpath and starts no RustFlow process. Exercises keyboard navigation and
  exact receipt and hold detail, unknown legacy pages, typed point misses and
  contradictory sealed point refusals. An already open page retains the held
  view after root turnover; reload shows the same receipt without the hold.
  A multi-shard fixture leaves unrelated members unavailable and asserts the
  exact GET sequence for asset/run prefix pagination, broad and absent
  prefixes, empty input, exact lookup, and root turnover. Correctly re-sealed
  members with wrong bounds, generation or detail ID still refuse.
  Also verifies original discovery/lineage/partition/check
  routes, separate declared and supplied claims, conflicting observations,
  inert text/URLs, corruption, missing pages, cross-generation binding and
  path rejection.
- `cargo test --offline --locked -p flow-store --lib catalog_read_keeps_the_transaction_cut`
  commits a second real accepted receipt on another connection after the read
  pins its transaction; only the refreshed read can see that receipt.
- Build `flow` with `cargo build --offline --locked -j 1 -p flow-cli --bin flow`
  and the helper with `cargo test --offline --locked -j 1 -p flow-cli --bin flow --no-run`
  into the same private target. With prepared Playwright and the wheel
  installed, run
  `"$CATALOG_BROWSER_PYTHON" -B web/catalog/native_invocation_browser_test.py "$INSTALLED_FLOW" "$CATALOG_FLOW_TEST_EXE" --installed`,
  where `CATALOG_FLOW_TEST_EXE` is the `flow` test executable printed by Cargo.
  Omit `--installed` and pass the source-built `flow` to exercise its existing route.
  The private test executable alone seeds native receipts and holds and records
  an audited release; the exporter only reads those records. Both exports run with the engine
  stopped. The test checks exact content and selection digest, malformed
  selectors, contradictory native evidence without root turnover, and
  GET-only Chromium reads of both generations after disconnecting the
  SQLite source.
- With the stock wheel installed and `TMPDIR` on Btrfs, run
  `"$CATALOG_BROWSER_PYTHON" -B web/catalog/native_browser_test.py --installed "$INSTALLED_FLOW"`.
  The same wheel supplies native acceptance, observation enrollment and
  publication, and the SDK segment publisher. The fixture verifies an older
  event arriving in a later segment, source-free turn replay, a later poison
  diagnostic with unchanged applied evidence, and refusal of a crossed
  registered source without root turnover. Chromium point reads the accepted
  asset and observed upstream claims over GET after both stores and source
  files are removed.
- For explicit-profile fixture coverage, build `flow` and `flow-local` from the same cut and run
  `PLAYWRIGHT_CHROMIUM_EXECUTABLE=/path/to/prepared/chromium python3 -B web/catalog/native_browser_test.py PATH_TO_FLOW PATH_TO_FLOW_LOCAL`
  with prepared Playwright and a non-tmpfs `TMPDIR`. Uses a private source-built
  SDK setup (not an installed-wheel qualification). Exercises a real accepted
  run and materialization (exact version with unknown schema and checks),
  real passive OpenLineage with two explicit paths,
  independent cuts and applied progress behind a poison turn, invalid scope
  without root turnover, and GET-only lookup with sources disconnected. The
  fixture prepares two native exports and atomically replaces only the served
  root while Chromium holds the first generation and all RustFlow commands
  have exited. The open page still reads the earlier asset version and run
  attempt from its generation by ID prefix; a fresh page finds the successor's
  run by exact ID and sees the narrower asset selection. Each page fetches the
  current root once and requests pages only from its own generation.
- For the selected archive join, run
  `cargo test --offline --locked -p flow-store --lib catalog_archive_ack_visibility_stays_at_native_read_cut`.
  Build the dedicated browser fixture helper with
  `cargo test --offline --locked -p flow-cli --bin flow --no-run`; pass the
  printed `deps/flow-…` test executable as the third argument to
  `native_browser_test.py`. This adds unacknowledged, missing and corrupt pin
  refusals (root unchanged). After the root switch, the browser fixture
  point-reads the exact acknowledged manifest bytes using the distinct
  generation-local paths displayed by the original and fresh views. The UI
  itself only displays those references. The helper uses the existing trusted
  writer only to prepare the disposable database and archive; the export path
  is read-only. This verifies reader pinning while the generation files remain
  available; it establishes no retention window or compaction authority.

### Installed managed packed history

Run `"$CATALOG_BROWSER_PYTHON" -B web/catalog/managed_packed_browser_test.py "$INSTALLED_FLOW"`
with the stock wheel and Chromium. The managed publisher joins one exact run
and 2–4 ACKed batch IDs to the retained `packed_layout` pin from `flow history
pack`. The v1 browser reads the pinned run detail and generation-local ACK
manifest copies over GET. It verifies the entire selected membership before
displaying exact outcomes, with no Parquet or engine access. The fixture also
reopens previous ordinary and packed generations and exercises refusals.

### Installed managed observation pair

On local Btrfs, run the managed browser fixture with `--observed-pair`:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/managed_native_browser_test.py \
  "$INSTALLED_FLOW" --observed-pair
```

The fixture applies byte-identical observations under independent stock
registrations, then advances just one source. It verifies shared observation
cut identity and separate source attribution, refuses incomplete or poisoned
pair selections, replays both retained managed roots with the observation
workspace offline, and browses the exact sealed GET pages in Chromium.

### Private stopped schema and transform fixture

Build the Linux capture fixture into a private Cargo target, then pass its
test executable (the `local_capture_inbox-…` path printed by Cargo) to the
browser check:

```sh
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox --no-run
RUSTFLOW_TEST_SCHEMA_SQLITE3=/absolute/path/to/sqlite3 \
PLAYWRIGHT_CHROMIUM_EXECUTABLE=/absolute/path/to/prepared/chromium \
python3 -B web/catalog/native_transform_browser_test.py /path/to/local_capture_inbox-…
```

The fixture resolves the exact accepted producer and original capture selection
in one read-only SQLite catalog transaction (source cut 1, reopened at head 3).
It opens the retained sealed source export, verifies the accepted landing bytes,
and checks the independently provisioned target schema snapshot. The native
capture producer does not authenticate a declaration. The fixture reopens the
operator-pinned owner's native named-return receipt for the exact Definition and
declaration references. It checks the separately submitted ordered consumer
Definition against the original recipe, then reads that `JobEvent` from the
owner's configured CAS. After the
fixture exits and removes all native sources, the existing fixture publisher stages ordinary
v1 pages from the checked projection, which binds the native cut to those page
details. Chromium shows that native cut and follows the reported declaration
from the target schema point to
the exact landing materialization, then follows the supplied capture window
to the source snapshot. Each has its own verified schema ID. The target version
is a schema observation of a sealed file, not an accepted target materialization.
There is no destination write, inferred row causality or consumption finality.

A wrong materialization, the valid later correction and a different cut for
the same accepted receipt cannot borrow the original projection. A valid
substituted declaration can yield a different caller-selected policy for the
same cut, receipt and batch. The capture-only read does not authenticate
that policy-to-declaration association; the consumer's retained recipe and
Definition do. A different accepted owner receipt with the same artifact pair,
a substituted declaration locator, a wrong policy, an unbound Definition or
missing verified bytes refuse before projection.
The publisher
refuses a mixed-cut handoff without changing files, and the browser's correction
lookup finds no entry. The missing-target view keeps the same native cut,
original landing identity and source evidence. The declaration is still
verified, but the target version, schema, checks and attached transform
display Unknown. In both views the browser
uses only bounded static GETs. This is a private fixture handoff, not a deployed
exporter, installed native selection path, or evidence for shared storage,
archives or restore. The private owner CAS is excluded from collection by the
fixture operator; the native receipt alone is not a collection guarantee.
Retained declaration custody does not replace an authorized historical target
reader.
## Stopped PostgreSQL local ordered merge

Run the installed orders fixture and stopped browser with a matching wheel
and a cached `postgres:16.4` image:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/postgres_ordered_browser_test.py "$WHEEL"
```

The fixture publishes the original held merge and later its exact
destination-confirmed no-op, alongside the independently confirmed audit.
The second cut also includes the changed successor.
Add `--worked-case` to run the same publication inside the composed R32-J
story: the four windows are captured through retained PostgreSQL schedule
wakes (v1 batch, explicit empty, v2 no-op, v2 change). The held merge is
published after its lease expires. It then survives repeated and fresh-target
requests and a PostgreSQL SIGKILL restart without another attempt. Only the
original destination receipt settles it before the successor applies. For an explicit
historical target read, add `"ordered_merge_destination": "/absolute/private/merge.sqlite"`
to the private `flow catalog export-postgres` profile with `ordered_consumption`.
This is the actual local SQLite inbox written by the stock ordered merge
under PostgreSQL coordination. The reader opens it read-only and checks the
original operation's receipt, deliveries and merge effect against the exact
accepted native confirmation, including its target incarnation. Requested
observations for a held merge or a missing, changed or crossed receipt refuse
the export. Omit the field for a native-only export.

The static view displays the recorded SQLite DDL digest and prior and
resulting row versions (digests of the original transaction's business row).
It also shows the fixed stock implementation and the exact SQLite upsert
statement it uses. Match influences are the fixed singleton key and, when a
row exists, the Rust same-order guard. The SQLite byte comparison of the
existing and proposed JSON body is the conflict-update filter. When the
receipt shows a write, the view shows the direct mappings from the stock
reader's normalized `order`, `units`, and `currency` into the corresponding
JSON members of `orders.body`. A confirmed no-op retains its prior row; it
does not write those values. The receipt identifies the executed insert,
update or retain outcome, rather than providing a general ordered `MERGE`
branch list. A held merge or an export without the optional locator shows
native transform provenance as **Unknown**.

The detached browser checks the historical effect's version and reader pins
against the destination receipt and native outcome and checks the recipe
against the fixed implementation version. The reader uses the original
effect record without querying the current orders table. The profile locator,
SQL parameter values, and private business row are never included in the
snapshot. Source snapshots and CAS are unavailable during export; PostgreSQL
and the SQLite files are offline before Chromium opens the sealed cuts.
These are facts about the bounded native stock merge and its normalized
input; they do not infer lineage from arbitrary SQL or promote reported
OpenLineage facets to executed behavior.
