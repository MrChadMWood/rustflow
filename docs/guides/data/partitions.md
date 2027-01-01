# Partition assets
<!-- generated: status partitions -->
<!-- end generated: status partitions -->

A partitioned asset is split by the keys of a *partition domain*: one key
per day, per region, per customer. Declare the domain on the asset, once.
A run names the partitions it covers, and every task that records the
asset works on those partitions.

## Declare an asset's partitions

Pass a domain to `asset(..., partitions=...)`:

```python
from rflow.local import asset, daily, dynamic, multi, static, task

days = asset("sales:daily", partitions=daily(timezone="America/New_York"),
             start="2024-01-01")
regional = asset("sales:regional",
                 partitions=multi(date=daily(), region=static(["us", "eu", "apac"])))
customers = asset("sales:customers", partitions=dynamic("customers"))

@task(assets=["sales:daily"], record_assets=True)
def total():
    return {"sales:daily": 1}
```

The planner reads these calls without running the file, so their
arguments are literal values. A task that produces a partitioned asset
records it: declaring the asset is enough (`record_assets=True` restates
it), and YAML lists it under the producer's `assets`. An asset no task records adds
nothing to the plan.

| Domain | Keys | Example key |
| --- | --- | --- |
| `hourly(timezone="UTC", *, offset=None, name=None)` | one per hour, keyed by its UTC start | `2024-03-01T05:00Z` |
| `daily(timezone="UTC", *, offset=None, name=None)` | one per day | `2024-03-01` |
| `weekly(timezone="UTC", *, week_start, offset=None, name=None)` | one per week, starting on `week_start` (`monday` to `sunday`), keyed by its first day | `2024-02-26` |
| `monthly(timezone="UTC", *, day=None, offset=None, name=None)` | one per month, starting on `day` (1 to 31, clamped to the month's last day) | `2024-03` |
| `static(keys, *, name=None)` | the listed keys, in order (at most 4096) | `us` |
| `dynamic(name)` | the keys you add with `rflow partitions add` | `acme` |
| `multi(*, name=None, **dimensions)` | one per combination of 2 to 8 dimensions, joined with `\|` | `2024-03-01\|us` |

`offset` moves a window's start (`"6h"`: a day runs from 06:00 to 06:00).
Keys of `static` and `dynamic` domains use letters, digits and `_ . : -`, at
most 128 characters.

Each domain has a name. Without `name=` it is derived from the definition:
`daily`, `daily.America.New_York`, `weekly.monday.at0600`, `monthly.day15`;
a static domain inside `multi` takes its dimension's name, and a `multi`
domain joins its dimension names (`date.region`). Two assets that use the
same domain map to each other key by key. One name with two definitions is
refused with `PARTITION_DOMAIN_CONFLICT`, naming both assets; pass `name=`
to tell them apart.

The asset's *extent* limits which keys of the domain it has: `start` and
`end` (time keys, inclusive), `exclude` (keys), and `include_open=True` to
count the window that has not ended yet. Another asset in the same domain
keeps its own extent.

In a YAML DAG, the same declaration goes in the `assets:` section:

```yaml
assets:
  sales:daily:
    partitions: {daily: {timezone: America/New_York}}
    start: "2024-01-01"
  sales:regional:
    partitions: {multi: {date: daily, region: {static: [us, eu, apac]}}}
producers:
  load:
    callable: tasks.load
    assets: [sales:daily, sales:regional]
```

A domain is `hourly`, `daily` or `monthly`, or one of `{hourly: {...}}`,
`{daily: {...}}`, `{weekly: {week-start: monday}}`, `{monthly: {day: 15}}`,
`{static: [KEY, ...]}`, `{dynamic: NAME}` and `{multi: {DIMENSION: DOMAIN}}`,
with an optional `name`. The time options are `timezone`, `offset`,
`week-start` and `day`; the extent keys are `start`, `end`, `exclude` and
`include-open`.

## Register domains and bindings with the project

In a [project](../automate/projects.md), `rflow project plan` registers what the flows
declare: each domain their recorded assets use (a time domain with the
timezone data it is pinned to, as a schedule is) and each asset's binding
to its domain:

```text
create partition_domain daily.America.New_York
create asset_partition sales:daily (domain daily.America.New_York)
```

A domain also declared in the project file's `partitions:` section must
have the same definition. An asset keeps its domain for life: a flow that
binds it to another domain, or two flows that bind it differently, are
refused with `ASSET_PARTITION_CONFLICT`. A changed extent shows as
`update asset_partition`. A run of a project flow needs its domains and
bindings applied.

## Run partitions

Name the partitions with `--partition KEY` (repeatable) or
`--partitions FIRST..LAST` (inclusive) or `--partitions all`. When the
flow's assets use more than one domain, prefix the domain:
`--partition region=eu`.

```sh
rflow run --target dev orders --partition 2024-03-01
rflow run --target dev orders --partitions 2024-03-01..2024-03-07
rflow deploy submit --flow orders --run-id march-1 --partition 2024-03-01 --target dev
```

A multi domain's partitions are selected by their multi keys
(`--partition 'date.region=2024-03-01|us'`), or by a selection of each of
its dimension domains, which together select every combination of them:

```sh
rflow run --target dev regional --partitions daily=2024-03-01..2024-03-02 \
  --partitions region=all
```

A selection of only some of the dimensions is refused with
`PARTITION_SELECTION_REQUIRED`, and one of more than 4096 combinations with
`PARTITION_SELECTION_TOO_LARGE`; split the work with `rflow backfills`.

The selection is part of the run: running the same partitions again
continues their unfinished run, and other partitions start a run of their
own. A key outside the domain is refused with `PARTITION_KEY_INVALID`; for
a dynamic domain that is a key that is not a member when the run starts
(never added, or retired; the message says which), and a
task output that no selected domain reaches with
`PARTITION_SELECTION_REQUIRED` (a task `--asset` skips needs none).

`--dry-run` prints each partitioned task's partitions (its *slices*) and
writes nothing:

```sh
rflow run --target dev orders --partitions 2024-03-01..2024-03-02 --dry-run
```

```json
{"dry_run":true,"tasks":{"total":{"inputs":[],"outputs":[{"asset":"sales:daily","count":2,
 "domain":"daily.America.New_York","slices":[{"key":"2024-03-01","state":"required"},
 {"key":"2024-03-02","state":"required"}],"states":{"required":2}, ...}]}},"version":1}
```

`rflow explain --run-id RUN --task TASK` shows the same `partitions` for a
submitted run.

A schedule selects partitions per tick with its `partitions` rule (see
"Schedule partitioned flows" in [Run flows on a schedule](../automate/schedules.md)), and
a sensor adds and retires dynamic members and requests runs of them (see
"Sensors" in [Run workers on a shared deployment](../deploy/shared-deployment.md)).

A run without a project (`rflow run flow.py --db run.db --partition us`)
registers its static, dynamic and multi domains and its bindings on its
first run. A time domain needs its pinned timezone data, so an asset in a
time domain runs as a project flow.

## Write a partitioned task

A task's body runs for the partitions its run selected (the plan's
*slices*), in one attempt. `partition_keys(asset)` names them, in partition
order, and `partition_window(asset, key)` gives a time partition's
`(start, end)` as UTC datetimes (`None` for a static or dynamic domain). A
body that calls neither declares nothing more.

Return one value per partition: a dict of partition key to value. A task
with one selected partition may return the bare value. Return `EMPTY` as a
partition's value, or as the whole asset's, when it has no data: the
slice is recorded as intentionally empty (`"coverage": "empty"`), which
is accepted evidence, not a missing slice. A return that leaves out a
selected partition, or adds one the run did not select, fails the task
(`output_codec`) and records nothing.

```python
from rflow.local import AssetResult, EMPTY, asset, daily, hourly, partition_keys, task

hours = asset("sales:hourly", partitions=hourly(), start="2024-01-01T00:00Z")
days = asset("sales:daily", partitions=daily("America/New_York"), start="2024-01-01")
rates = asset("fx:rates")

@task(assets=["sales:daily", "sales:summary"], record_assets=True,
      checks={"positive": "sales:daily"})
def total(hourly=hours.data(), rates=rates.data()):
    by_day = {}
    for day in partition_keys(days):
        inside = hourly.within(day)
        by_day[day] = sum(inside.values()) * rates["usd"] if inside else EMPTY
    values = [value for value in by_day.values() if value is not EMPTY]
    return AssetResult({"sales:daily": by_day, "sales:summary": sum(values)},
                       checks={"positive": True})
```

A check over a partitioned asset is reported per partition: `True`,
`False` or `"error"` for every partition with a value, or a dict of
partition key to verdict. A partition returned `EMPTY` has no value to
check.

### Read the run's partitions in any task

Every task of a run that selects partitions can ask which ones, without
recording an asset. `partition_keys("sources")` takes a domain's name (or
its declaration, `dynamic("sources")`); `partition_keys(archive)` takes a
partitioned asset whose domain the run selects. Both return the run's
selected keys at the membership pinned when the run was submitted:
`--partitions sources=all` is resolved once, then, so a member added while
the run is going is not in it, and an asset's keys are those keys within
its extent, exactly the partitions the task that records the asset
produces. A selection of every dimension of a multi domain gives the
multi domain's keys as their product. `partition_window` works the same
way. A domain the run did not select raises `LookupError` saying so.
Nothing is declared for it, so a plain task with `retry` and
`loss_policy="retry_safe"` reads it too:

```python
from rflow.local import asset, dynamic, partition_keys, task
from caption_helpers import download  # your installed package

archive = asset("captions:archive", partitions=dynamic("sources"))

@task(retry={"delay_ms": 1000, "max_retries": 3}, loss_policy="retry_safe")
def fetch():
    return {source: download(source) for source in partition_keys("sources")}

@task(inputs={"pages": "fetch"}, assets=["captions:archive"], record_assets=True)
def index(pages):
    return {source: pages[source] for source in partition_keys(archive)}
```

`run_context().partitions` holds the request as submitted (`{"sources":
"all"}`), not the keys.

## Read an asset's data

`ASSET.data()` as a parameter's default makes an *input port*: the
parameter receives the asset's current data when the task runs. An
unpartitioned asset arrives as its value (`None` when it is empty). A
partitioned one arrives as `Slices`: a read-only mapping of partition key
to value, in partition order, each value decoded when first read.

| `Slices` | Meaning |
| --- | --- |
| `slices[key]`, iteration, `len` | the slices with a value |
| `.empty` | the keys recorded `EMPTY`: absent, not missing |
| `.missing` | the keys with no record (only under `missing="allow"`) |
| `.window(key)` | a time slice's `(start, end)`, or `None` |
| `.within(key)` | the slices inside the window of the task's own partition `key`, as `Slices` |

Which slices a port reads follows from the task's own partitions, and is
inferred: the same domain reads key by key, a time domain into another
time domain reads every window that intersects (hours into a New York day:
23, 24 or 25 of them), and an unpartitioned side reads or produces the
whole asset. A task with no partitioned output reads the slices of the
run's selection. Declare only what inference cannot know:

| Argument | Meaning |
| --- | --- |
| `mapping=window(offset=-1)` | the previous period; `window(span=7)`, the last seven |
| `mapping=latest(3)` | the last three members |
| `mapping="all"` | every member of the input's domain |
| `mapping={"eu": ["de", "fr"], "na": ["us"]}` | a static relation, downstream key to input keys |
| `mapping=dimensions(date=window(span=2), region=("area", {...}))` | per input dimension of a `multi` asset: a mapping from the dimension of the same name, `(DIMENSION, mapping)`, or `"all"` |
| `missing="fail"` (default), `"wait"`, `"allow"` | a slice with no record fails the task before its body runs, waits for it, or runs without it (listed in `.missing`) |
| `from_=ASSET` | the one output asset whose partitions the mapping starts from |

The arguments are literal values. The slices are pinned at the task's
first admission: a retry or a resumed run reads the same records. A
`missing="fail"` slice fails the task with `input_missing`.

`rflow run --dry-run` lists each port's slices, and the run report lists
each recorded partition under its asset's `partitions`, with its coverage
and checks:

```json
"materializations": {"sales:daily": {"checks": {}, "partitions": {
  "2024-11-03": {"coverage": "value", "partition": "2024-11-03", "slot": "asset_00@2024-11-03",
                 "size": 3, "digest": "sha256:...", "accepted_at_ms": 1730600000000,
                 "checks": {"positive": {"severity": "error", "verdict": "pass"}}},
  "2024-11-05": {"coverage": "empty", "partition": "2024-11-05", "accepted_at_ms": 1730600000000,
                 "checks": {}}}}}
```

From Python, `rflow.local.run(source, db=..., partitions=...)` takes a key,
a `FIRST..LAST` range, `"all"`, or a list of them, as `--partition` and
`--partitions` do.

In a YAML DAG, an input port is an `inputs` entry that names an asset
instead of a task, on a plain function whose parameter has no default:

```yaml
assets:
  sales:hourly: {partitions: hourly, start: "2024-01-01T00:00Z"}
  sales:daily: {partitions: {daily: {timezone: America/New_York}}, start: "2024-01-01"}
producers:
  total:
    callable: tasks.total
    assets: [sales:daily, sales:summary]
    inputs:
      hourly: {asset: sales:hourly}
      rates: {asset: fx:rates, missing: allow}
      before: {asset: sales:daily, mapping: {window: {offset: -1}}, missing: wait}
```

`mapping`, `missing` and `from` mean what `mapping=`, `missing=` and
`from_=` mean, and the YAML and the Python declarations lower to the same
plan:

| YAML `mapping` | Python `mapping=` |
| --- | --- |
| `window`, `{window: {offset: -1, span: 7}}` | `window()`, `window(offset=-1, span=7)` |
| `{latest: 3}` | `latest(3)` |
| `all`, `identity` | `"all"`, `"identity"` |
| `{static: {eu: [de, fr], na: us}}` | `{"eu": ["de", "fr"], "na": "us"}` |
| `{dimensions: {date: {window: {span: 2}}, region: all}}` | `dimensions(date=window(span=2), region="all")` |
| `{dimensions: {region: {from: area, mapping: {static: {...}}}}}` | `dimensions(region=("area", {...}))` |

A bad entry is refused when the flow is planned, naming the producer's
line: `PARTITION_MAPPING_INVALID` or `PARTITION_MISSING_INVALID` for a
value, `YAML_INVALID_INPUT_PORT` for an entry that mixes `asset` with
`task` or `output`, names an invalid key, or gives `mapping`, `missing` or
`from` without `asset`.

## Run only some assets

`--asset KEY` (repeatable) runs only the tasks that record those assets,
with the tasks they need through their dependencies; the other tasks of the
flow are skipped (`not_selected`). An asset a task reads is not rerun for
it: the task reads the stored partitions. A skipped task needs no
partitions, so the run selects only the domains of the tasks that run.

```sh
rflow run --target dev orders --partition 2024-03-01 --asset sales:report
```

An asset no task of the flow records is refused with
`SELECT_UNKNOWN_ASSET`.

## Check partition status

`rflow partitions status ASSET` lists the asset's partitions, each with a
status:

| Status | Meaning |
| --- | --- |
| `missing` | No record of the partition |
| `empty` | The partition was accepted as empty (an empty partition is not missing) |
| `current` | It holds a value, and every partition it was computed from is unchanged |
| `stale` | A partition it was computed from has a newer record now (`changed` names it) |
| `in_progress` | An unfinished run will write it (`producers`); `standing` keeps the status underneath |
| `unknown` | Its domain is retired, or the run that wrote it, or the inputs it read, are gone |

```sh
rflow partitions status sales:report --target dev
rflow partitions status sales:report --partitions 2024-03-01..2024-03-07 --target dev
rflow partitions status sales:report --last 7 --only stale --target dev
```

`--partition KEY`, `--partitions FIRST..LAST` or `--last N` (the last N
partitions; for a time domain, the last N closed windows) choose the
partitions; without one the command lists every partition, a page at a
time (`--after KEY` continues from `next_after`). `--only STATUS` keeps one
status (a partition in progress is `in_progress`, not `missing`). The answer also counts each status on the page and shows each
partition's current record. Nothing is inferred from code versions or
times: staleness compares the records a partition read with the records
of those partitions now.

## Run partitions when their inputs change

A trigger (`triggers:` in the project file) can watch partitions: its
condition is evaluated once per partition, with the statuses `rflow
partitions status` shows, and it starts one run of its flow for each
partition where it is true, selecting that partition.

```yaml
triggers:
  refresh-report:
    flow: report
    every: 1m
    when:
      all:
        - {deps: "sales:report", all: materialized, partitions: {last: 7}}
        - any:
            - {asset: "sales:report", is: missing, partitions: {last: 7}}
            - {asset: "sales:report", is: stale, partitions: {last: 7}}
```

`{deps: "sales:report", all: materialized}` is true for a partition of
`sales:report` when every partition `report` reads to compute it has a
value; with `missing` and `stale`, the trigger runs each report that was
never written or whose inputs changed. An empty partition is not
`missing`. `partitions:` names the partitions to consider (`latest`, the
default for a time domain, `all`, `{last: N}`, `{range: [FIRST, LAST]}` or
`{keys: [...]}`). A partition whose run is still open is not requested
again, and one whose run failed is requested again only when its inputs
change. `rflow triggers show refresh-report --target dev` counts the
partitions that were true, false or unknown, with their reasons.
The fields are in [the project file reference](../../reference/project-file.md#triggers).

## Rerun a partition

`rflow rerun --partition KEY` (or `--partitions FIRST..LAST`) reruns only
those partitions of the parent run: the selected tasks, and every task of
the parent whose partitions the narrower selection changes, run on them;
tasks the selection does not change are bound to the parent's results.
The other partitions are not touched and keep the parent's records.

```sh
rflow rerun flows/orders.py --parent march --run-id march-fix --from load \
    --downstream --partition 2024-03-02 --target dev
```

A partition outside the parent's selection is refused with
`RERUN_PARTITION_OUTSIDE_PARENT`. After an upstream partition is rerun,
`rflow partitions status` shows the partitions computed from its old
record as `stale` until they are run again.

## Backfill partitions

`rflow backfills create FLOW --partitions` runs a campaign over an asset's
partitions on a shared deployment, one member run per chunk of partitions
(see [backfill a flow](../automate/schedules.md#backfill-a-flow-on-a-deployment) for
the rest of the campaign commands):

```sh
rflow backfills create orders --partitions 2024-03-01..2024-03-31 --chunk 7 --target prod
rflow backfills create stores --partitions all --target prod
rflow backfills create orders --partition 2024-03-02 --partition 2024-03-09 --target prod
rflow backfills create orders --partitions 2024-03-01..2024-03-31 --reprocess stale \
    --asset sales:report --target prod
rflow backfills create captions --partitions 'source.month=alpha|2024-01..alpha|2024-06' \
    --chunk 2 --name hist-alpha --target prod
rflow backfills show orders.bf-3f9a1c0e2b7d --target prod
```

- `--partitions [DOMAIN=]FIRST..LAST`, `--partitions [DOMAIN=]all` or a
  repeated `--partition [DOMAIN=]KEY` choose the partitions. `DOMAIN=` may
  be left out when the flow's outputs use one domain.
- A multi domain takes the selection `rflow run` takes: multi keys, or a
  range whose ends differ in one time dimension
  (`source.month=alpha|2024-01..alpha|2024-06`). A range varying two
  dimensions or a dimension with no order is `PARTITION_RANGE_UNORDERED`;
  `all` would enumerate every combination and is
  `PARTITION_SELECTION_UNBOUNDED`. The members are the selected multi keys
  in order: a range in time order, a `--partition` list first dimension,
  then the next (time keys in time order). Reprocess rules, holds, `show`
  and `rflow partitions status` work per multi key; a key whose dimension
  key is not a member at the pinned revision is not run (`nonexistent`).
- The campaign pins the domain's revision when it is created (for a multi
  domain, each dimension's). A dynamic domain's members added, retired or
  reintroduced afterwards do not change it; a new campaign sees them.
- `--chunk N` (default 1) puts up to N partitions in one run. Consecutive
  windows of a time domain run as one range, multi keys as a key list; the
  run is `NAME:KEY`, `KEY` the chunk's first partition, or `p-` and a
  digest of it when that key holds a `|` or is longer than 64 bytes.
- `--reprocess missing` (the default) runs the partitions without a record,
  `stale` the stale ones, `all` every one; an empty or current partition is
  not run again, and a partition in progress is passed over.
- `--reprocess failed` reads the earlier campaigns of the flow over the
  same domain, newest first: a partition whose newest member run failed or
  was cancelled runs again, even if an older run recorded it, unless every
  output the campaign judges has a record of it accepted after that member
  run ended (as `rflow partitions status` shows it), for example one a
  later `rflow run --partition` wrote outside any campaign. A partition so
  written since, or whose newest member run succeeded, is not run
  (`not_run` counts it as `succeeded`); one no earlier campaign ran is
  treated as under `missing`.
- `--asset KEY` (repeatable) runs only the tasks that record those assets,
  as `rflow run --asset` does, and judges the status of those assets only.
- `show` adds `slices`: the domain and its pinned revision, the chunk, the
  partitions requested, how many ran in members `pending`, `running`,
  `succeeded`, `failed`, `cancelled` or `skipped`, how many were
  `materialized` or `empty`, and the ones not run by status (`not_run`).

### Automatic backfill of partitions

A flow whose outputs use one partition domain fills partitions, not ticks,
when its `backfill:` block is set (see [automatic
backfill](../../reference/project-file.md#automatic-backfill)): each evaluation
examines the partitions after those it already considered, up to
`max-members`, from `lookback` to the last closed window (for a static or
dynamic domain, in member order). A partition that is `missing` is filled
by one partition campaign with `reprocess: missing`.
For a multi domain the partitions are the combinations of its dimensions'
partitions (time windows in the same range, static keys, the dynamic
domain's current members), examined first dimension, then the next: a new
dynamic member is caught up along time at the policy's next evaluation,
and a newly closed window is filled for every member. A partition a
scheduled run failed to write is never filled automatically; a partition
in progress, or one a scheduled run is about to write, stops the scan
until it ends. `stale` partitions are not filled automatically; run them
with `--reprocess stale`.

## Inspect partitions after a run

The static catalog, the OpenLineage export and the history archive read
what the run stored; they never recompute it.

```sh
rflow catalog export-engine catalog/ --db run.db
rflow catalog openlineage-engine --db run.db --run-id RUN
```

- In the catalog, a partitioned asset's **Partitions** tab names its domain
  and the revision read, and shows each key: a static domain lists every
  declared key, a key without a record as missing; an accepted empty
  partition is *completed empty*. The run page shows the partitions
  selected at submission, and an invocation's receipt the input partitions
  its admission pinned, with the record each one read.
- In OpenLineage, the run's DAG event carries `rflow_partitions` (the
  pinned selection), and a partitioned asset is one dataset whose
  `rflow_slices` facet lists the partitions written or pinned (above 64,
  the first, the last and a digest of the full list). Each task's declared
  event lists its partitioned inputs and outputs with their mappings.
- In the history archive, each run states its selection, its pinned input
  partitions and every partition it wrote with its checks, and each batch
  the domain revisions its runs pinned, so a removed run's partitions stay
  readable after the domain changes.
