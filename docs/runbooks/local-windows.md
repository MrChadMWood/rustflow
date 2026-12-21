# Bind partition windows

Bind sparse, civil or registered partition windows to a SQLite DAG and publish mapped days. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Bind a sparse monthly input window to a SQLite DAG

Use `flow mapped bind-window` to check the named inputs of one
downstream task against a pinned civil-month window. The producer slots are
explicit UTC instants, so two instants at a fall fold remain distinct. Use
an owner-private profile with the exact calendar bytes. For example:

```json
{
  "version": 1,
  "consumer": "total",
  "tzif_hex": "<lowercase hex of the approved TZif file>",
  "horizon_start_utc": 1672531200,
  "horizon_end_utc": 1735689600,
  "anchor_local_seconds": 1709251200,
  "preceding_months": 1,
  "members": [
    {"utc_seconds": 1709182800, "producer": "leap_day", "input": "first"},
    {"utc_seconds": 1710046800, "producer": "spring_day", "input": "second"}
  ]
}
```

The anchor is local epoch seconds at the first midnight of the target month.
The example covers February and March 2024 in `America/New_York`; use its
TZif bytes with those coordinates. List members in strictly increasing UTC
order, one producer task per slot. A graph allows up to 64 tasks,
leaving at most 63 members for one consumer. The target and any preceding
months must fit inside the pinned calendar horizon. The downstream task
declares the selected `input` → `producer` edges as
`@task(inputs={...})` bindings. A member outside the proven window is excluded.
A date not declared in `members` never creates an input.

```sh
flow mapped bind-window "$profile" "$graph"
# Retain the returned window_pin, graph_revision and plan_revision.
flow mapped run-window "$profile" "$graph" --db "$db" \
  --window-pin "$WINDOW_PIN" --plan-revision "$PLAN_REVISION"
flow recovery-status --db "$db"
flow mapped inspect-window "$profile" --db "$db" --incarnation "$INCARNATION" \
  --window-pin "$WINDOW_PIN" --graph-revision "$GRAPH_REVISION"
```

`run-window` rechecks both pins and the exact named inputs. The runner
validates the window declaration before dispatch and stores a plan revision
that commits to both the window pin and the graph revision. This
route supports one fresh, unconfigured SQLite DAG of inline scalar tasks.
A required producer without an accepted successful output blocks the
downstream task through the DATA edge.

To stop after one attempt, add `--max-attempts 1` to `run-window`. Exit status
`1` with the run report means the DAG is incomplete. Resume the same
database with the original graph, profile, and pins:

```sh
flow mapped resume-window "$profile" "$graph" --db "$db" \
  --window-pin "$WINDOW_PIN" --plan-revision "$PLAN_REVISION"
```

Add `--max-attempts 1` to `resume-window` to stop after one more attempt.
Resume verifies the retained plan and DATA bindings before claiming work, and
reuses accepted producer outputs. A terminal producer failure still blocks
its consumer. A different valid window with the same named edges is refused.

Use the incarnation from `recovery-status`. `inspect-window` can run with the
graph file and workers offline. It recomputes the plan revision from the
owner-retained profile and graph revision, then checks that revision, the
sealed input bindings, and accepted producer receipts in one native snapshot.
A different window with identical named inputs cannot reopen the original
run. An input listed in `required_inputs` with `null` in `output_evidence` is
missing an accepted successful output. Neither report authorizes execution
or establishes asset materialization.

To give the same consumer an independently mapped input, add an `exact_input`
object to the profile:

```json
{
  "input": "reference",
  "producer": "load_reference",
  "source_partition": "baseline-2023",
  "target_partition": "comparison"
}
```

This declares a static mapping from one text coordinate to another, independent
of the monthly calendar. Add `"reference": "load_reference"` to the consumer's
input bindings alongside the selected window edges. The name must be
distinct from the selected window input names.

`bind-window` now also prints an `exact_input_pin` and its mapping relation
revision. Retain that pin and pass `--exact-input-pin "$EXACT_INPUT_PIN"` to
`run-window`, `resume-window`, and `inspect-window`. The durable plan revision
commits to both pins. Each input's accepted receipt is reported under its name
in `output_evidence`, including `null` for any required input without a
successful output. Each mapping can change without changing the other mapping's
pin, but any change requires a new run. Profiles without `exact_input` retain
their original commands, pins, and revisions.

For an unpartitioned side input, use this alternative `exact_input` declaration:

```json
{
  "kind": "unpartitioned",
  "input": "reference",
  "producer": "load_reference"
}
```

Use the same DATA edge and `--exact-input-pin` commands. Use a producer
outside the window's member list and a distinct input name. Do not supply
`source_partition` or `target_partition`: stopped inspection reports the side
binding without coordinates or a mapping relation, and reports its exact
accepted receipt separately from the window receipts. Changing between
partitioned and unpartitioned side inputs changes the exact-input and plan pins
even when the graph and window are identical. An unsuccessful side producer
leaves its required receipt absent and blocks the consumer. This still runs an
unconfigured inline-scalar SQLite DAG unless the owner selects the civil
publication below. Stopped `output_evidence` names original producer task
receipts, not accepted output-partition coverage.

### Bind a sparse civil week with an unpartitioned input

For a SQLite scalar DAG, use profile `version: 1` and replace
`preceding_months` with an explicit `week_start` (`"monday"` through
`"sunday"`). Set `anchor_local_seconds` to the local epoch seconds of a
midnight on that weekday. For example, `"week_start": "wednesday"` and
`"anchor_local_seconds": 1730246400` select October 30 through November 6,
2024 (end excluded). With the pinned `America/New_York` calendar, that week
spans 169 UTC hours; `1730610000` and `1730613600` are the two distinct
local 01:00 slots on November 3. The opening slot is eligible and a slot
starting at the closing boundary is not.

List the sparse hourly producer starts as UTC seconds in `members`. Selected
members must start on a local clock hour. Both week boundaries must resolve
uniquely within the pinned calendar; internal gaps do not synthesize
members, and folds do not collapse distinct UTC starts. If using
[`registered_source`](#bind-a-month-to-registered-dynamic-membership), keep the
exact registered space and membership available, including during stopped
inspection. An active axis value without a registered tuple is not an input.

Declare the `unpartitioned` `exact_input` shown above for the independent
whole input. Bind and keep all the original pins, including
`--exact-input-pin` on run, resume and inspection. Stopped inspection needs
the profile and database, not the source graph or a CAS. A different week
does not resume the original run, even if it selects the same named edges.

For scalar execution do not set any `selected_*publication` fields. To publish
with a registered weekly input, use the v3 route below and explicitly select
the publication month separately from the input week.

### Bind a registered hourly week for one renamed region

Use the scalar weekly profile and the independent unpartitioned `exact_input`.
In the [owner-private registry](#bind-a-month-to-registered-dynamic-membership),
register a source space with `axes: ["region", "utc_seconds"]` and list the
actual tuples. For example:

```json
{"region":{"tag":"text","value":"raw-harbor"},"utc_seconds":{"tag":"int","decimal":"1730260800"}}
```

Use the exact source space in `registered_source`. Match every registered
tuple with one profile member **in registered member order**: the example
tuple could use `{"region":"raw-harbor","utc_seconds":1730260800,"input":"opening","producer":"a_open"}`.
Two tuples may have the same UTC second and different regions. Do not add
rows for missing combinations, even when both axis values occur elsewhere.

Register two static `partition_space` records with `axes: ["region"]`, each
with one tagged text member: the source label (for example `raw-harbor`) and
the renamed target label (for example `service-coast`). Then use
`flow mapped register-partition` to register this owner-private declaration:

```json
{
  "kind": "partition_mapping",
  "payload": {
    "source_space_revision_id": "<source label space record_id>",
    "target_space_revision_id": "<target label space record_id>",
    "pairs": [[0, 0]]
  }
}
```

Set `"registered_region_mapping": "<mapping record_id>"` in the window profile.
The planner selects only actual tuples in the pinned civil week whose region
matches the source label of the rename. It refuses an empty window-region
intersection; the whole side input alone does not authorize this run. The DAG
must contain only the selected scalar producers, the whole input producer,
and their consumer with exactly those DATA edges. It must not contain the
unselected producers, even as disconnected tasks. Version 1 of this weekly
profile runs without publishing. Only version 3 can publish with these
inputs, as described below. Neither supports codecs, configured placement or
PostgreSQL.

Use `bind-window`, `run-window`, `resume-window` and `inspect-window` with the
same pins as the scalar weekly route. `bind-window` reports the mapping
revision, both labels, exact source member indices and the composed relation
revision. A different rename changes the window and plan pins even when the
edges are unchanged. Stopped inspection still needs the exact
registered evidence; it reports the original named producer receipts without
running Python task bodies or reading an artifact store.

### Publish one mapped civil day on SQLite

With inline sparse monthly members and one `unpartitioned` side input, add
`"selected_publication":{"asset":"daily:total","day_start_local_seconds":1730592000}`
to the owner-private window profile. The integer denotes local midnight
(November 3, 2024 in the example), not UTC midnight of the output interval.
The sink must declare just `assets=["daily:total"]` and return one `bytes`
value of at most 2,048 bytes. The graph must consist of that sink and the exact
inline scalar roots in the bound inputs. An asset declaration alone cannot
publish.

Run `bind-window` again and retain its `window_pin`, `graph_revision`,
`plan_revision` and `exact_input_pin`. Use those pins as above, adding
`--artifact-root "$private_cas"` to `run-window` and `resume-window`. The root
must already be a private local directory suitable for the managed CAS. Keep
the original database and root; for resume also pass `--incarnation` from
the run response. `--max-attempts 1` can stop before the sink runs. Use
`inspect-window` with the original profile and pins; it needs neither the
graph nor the CAS. Its `requested_coverage` describes the exact day and UTC
intervals even if the sink cannot run. `accepted_coverage` is empty until the
original fenced sink accepts the verified bytes. After that it contains the
native materialization ID, coordinate ID, binding, artifact reference and
original receipt. A failed input cannot publish; an uncertain sink does not
automatically rerun. This is one SQLite publication, not a general
partitioned materialization, restore, or activation route.

### Publish a civil day and an unpartitioned sibling together

Use profile `version: 2` and replace `selected_publication` with:

```json
{
  "selected_mixed_publication": {
    "civil": {"asset": "daily:total", "day_start_local_seconds": 1730592000},
    "unpartitioned_asset": "summary:total"
  }
}
```

Keep the same exact mapped inputs. Declare both asset keys on the sink and
return a dictionary containing both keys with `bytes` values, at most 2,048
bytes combined. Bind the new graph and profile before running. The same
`run-window`, `resume-window`, and stopped `inspect-window` commands apply.

Inspection lists the two requested slots separately. A successful publication
shows two accepted outputs with distinct bindings and artifacts on the same
original receipt. A missing slot or staging failure publishes neither. Bytes
already staged may remain in the CAS without accepted coverage. An uncertain
attempt retains its fence without automatic repeat. This profile is limited to
a fresh owner-private SQLite run with those two required outputs.

### Publish two selected civil days and an unpartitioned sibling

Use profile `version: 3` and replace the previous publication field with
`selected_two_day_publication`. Include `civil` as above,
`second_day_start_local_seconds: 1730764800`, and
`unpartitioned_asset: "summary:total"`. This selects November 3 and November
5 in the example, with no coverage implied for November 4. To publish more
days of the same asset, add `further_day_start_local_seconds` with later
local midnights in increasing order, all in the same month; each day is
another required slot keyed `civil-day:<local start>`.

The sink declares the two assets as before, but returns bytes by **slot**:
`"civil-day:1730592000"`, `"civil-day:1730764800"`, and `"whole-asset"`.
Every slot is required; together they may contain at most 2,048 bytes.
Re-bind and use the new pins with the same SQLite run, resume, and inspection
commands. Inspection lists every requested slot and, after completion,
one accepted artifact per slot on one original receipt. On interruption or partial
staging, resume cannot publish a subset or repeat an unresolved sink.
This profile accepts either inline membership or an exact registered sparse
UTC space as described below. Versions 1 and 2 of publication still use
inline membership only.

For a **registered weekly** input, keep `week_start` and the week anchor,
omit `preceding_months`, and add
`"publication_month_start_local_seconds": 1730419200` to the v3 profile for
November 2024. Both day slots must fall within that native civil month, even
when the input week crosses a month boundary. Use the returned
`--publication-pin` with run, resume and inspection, in addition to the
original window and exact input pins. Monthly profiles do not set the extra
field or pin. Changing the month requires a new bind and a new run; it cannot
relocate or replay the retained receipt.

For a [registered hourly week with a region rename](#bind-a-registered-hourly-week-for-one-renamed-region),
keep the exact `registered_source`, `registered_region_mapping`, tuple rows
and whole input when switching to v3. The regional window pin and exact-input
pin do not change. Declare the two output assets on the sink and re-bind to
get the new graph and plan revisions and the independent publication pin.
Another region at the same hour cannot replace selected DATA. Changing the
week or rename cannot reopen the original run, even when the requested output
coordinates are unchanged. Inspection still needs the original registry.

### Bind a month to registered dynamic membership

Use an owner-private local partition registry when the sparse source membership
can change. The registry uses the existing native metadata store and its SQLite
build and filesystem requirements; the DAG still uses the SQLite task
database. Initialize the registry and retain the returned `workspace_id`:

```sh
flow mapped init-partitions "$registry" "$INIT_INTENT"
flow mapped register-partition "$registry" "$membership_declaration" "$MEMBERSHIP_INTENT"
flow mapped register-partition "$registry" "$space_declaration" "$SPACE_INTENT"
```

Each intent is a distinct native `command:r128:` ID. Each declaration is an
owner-private JSON file with `kind` and `payload`. First register a
`partition_membership` payload with `axis: "utc_seconds"`, `value_type: "INT"`,
`previous_revision_id` (initially `null`), and canonical `active_values` and
`retired_values` arrays of `{"tag":"int","decimal":"1709182800"}`-style values.
Then register a `partition_space` with `axes: ["utc_seconds"]`, an explicit
`members` array of objects keyed by `utc_seconds`, and:

```json
{"axis_definitions":{"utc_seconds":{"kind":"DYNAMIC","membership_revision_id":"<membership record_id>"}}}
```

Add this field to the monthly window profile:

```json
{"registered_source":{"registry":"/absolute/private/partitions","workspace_id":"<workspace_id>","space_revision":"<space record_id>"}}
```

The profile's `members` must match the registered sparse coordinates exactly,
and still declare each coordinate's producer and input names. An
active axis value without a tuple in the space does not create an input.
For version 3 publication, keep the independent unpartitioned DATA input and
the same three output slots. The registered workspace, sparse space, and
membership revision are bound into the window pin and therefore the plan
revision; the output coordinates and logical write scopes are unchanged.
`bind-window`, run, resume, and stopped inspection require the exact registered
space, not the current membership. If the original registry evidence is
unavailable or crossed, the mapped command refuses without reporting coverage
or granting execution, even for a settled run. Restore access to that exact
registry and use the original profile and pins. Stopped inspection needs
neither the graph file nor the artifact store.

To add a coordinate, register a successor membership referring to its original
`record_id`, then register a new sparse space for the successor. Bind the new
profile and graph and start a fresh task database. A stopped run continues to
use its original revision and receipts even after the successor is registered.
To retire a coordinate, register a successor membership with the value
inactive and omit its tuple from the new sparse space. A fresh run bound to
that revision does not claim its producer. To reintroduce it, register another
successor with the same coordinate active and include the tuple in its sparse
space. Bind that revision for a fresh run; the prior runs keep their original
selection and receipts.

### Bind All upstream members to a SQLite DAG

Register the sparse source space and the target space, then use
`flow mapped register-partition` with an owner-private declaration:

```json
{
  "kind": "partition_mapping",
  "payload": {
    "policy": "ALL",
    "source_space_revision_id": "<source space record_id>",
    "target_space_revision_id": "<target space record_id>"
  }
}
```

An All declaration has no `pairs`. Every valid target anchor selects the
actual registered tuples in the exact source revision, in member-index order.
Static axis values and active dynamic keys do not imply additional tuples.
The source space pins any dynamic membership revisions it uses.

Create an owner-private profile (mode `0600`) with `version: 1`, an absolute
`registry` path, its `workspace_id`, `read_cut` as a decimal string (for
example the mapping registration receipt's `committed_sequence`),
`mapping_revision`, zero-based `anchor_index` in the target space, and
the `consumer` task name. Its `inputs` list has one row per source member
in order. For example:

```json
{
  "member_index": 0,
  "coordinate": {"region": {"tag": "text", "value": "coast"}},
  "input": "coast",
  "producer": "load_coast"
}
```

The DAG must contain exactly those distinct scalar root producers and the one
consumer, with the declared DATA arguments (`coast` comes from `load_coast`
in this example). Bind it and keep the returned `pin` and `plan_revision`:

```sh
flow mapped bind-all all.json dag.py
flow mapped run-all all.json dag.py --db run.db --all-pin "$PIN" --plan-revision "$REV"
flow mapped resume-all all.json dag.py --db run.db --all-pin "$PIN" --plan-revision "$REV"
```

On run and resume, the native runner resolves the exact registry cut again
before dispatch and commits the pin into the DAG revision. Keep the
original profile, graph, and readable registry history to reopen the run.
Discovery, retirement, and reintroduction do not change the original
requirements; to include a different membership, register a fresh space and
mapping, bind the matching graph, and use a fresh run database. Even a later
cut that resolves to the same members cannot resume the original run.

A registered empty source is `NO_DEPENDENCIES`: use `inputs: []` and a
consumer with no prerequisites. Missing records, a relation not yet born at
the supplied cut, a wrong anchor, or crossed coordinate bindings are refusals,
not empty membership. The route uses the existing SQLite task
and predecessor bounds (at most 63 source tasks plus one consumer), along
with the registry reader and planner limits. It does not expand products of
axis values or accept partial results when a limit is exceeded. This route
does not select a civil window, publish mapped outputs, or support
PostgreSQL, rerun selection, placement, or linked repair.
