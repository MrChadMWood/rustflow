# Find and refresh stale partitions
<!-- generated: status partitions -->
<!-- end generated: status partitions -->

Every partition of an asset has a status: whether it was written, whether it
was written empty, and whether the partitions it was computed from have
changed since. Read the statuses to find what needs running, and fill or
refresh partitions in bulk with a backfill, by hand or automatically.

You need the project of [Partition assets](partitions.md), with the monthly
report of [Read partitioned inputs](partition-inputs.md).

## Example

Fix one day of December by rerunning it, then look at the monthly total
that was computed from the old record:

```sh
rflow rerun flows/orders.py --parent december --run-id december-fix --from total \
    --partition 2026-12-02 --target local > /dev/null 2>&1
rflow partitions status shop:monthly_total --target local
```

```json title="Output"
{"asset": "shop:monthly_total", "counts": {"stale": 1}, "slices": [{"key": "2026-12", "status": "stale",
  "changed": [{"asset": "shop:daily_total", "key": "2026-12-02", "parameter": "days"}],
  "record": {"run": "report-december", "task": "month"}}]}
```

`changed` names the input partition that has a newer record than the one
the month read. Nothing is inferred from code versions or times: a status
compares the records a partition read with the records of those partitions
now.

## Read the statuses

| Status | Meaning |
| --- | --- |
| `missing` | no record of the partition |
| `empty` | accepted as empty: it is not missing |
| `current` | it holds a value, and every partition it was computed from is unchanged |
| `stale` | a partition it was computed from has a newer record (`changed` names it) |
| `in_progress` | an unfinished run will write it (`producers`); `standing` keeps the status underneath |
| `unknown` | its domain is retired, or the run that wrote it or the inputs it read are gone |

`--partition KEY`, `--partitions FIRST..LAST` or `--last N` (for a time
domain, the last N closed windows) choose the partitions; without one, the
command lists every partition a page at a time (`--after KEY` continues
from `next_after`). `--only STATUS` keeps one status. The answer counts each
status and shows each partition's current record.

## Rerun some partitions

`rflow rerun --partition KEY` (or `--partitions FIRST..LAST`) reruns only
those partitions of the parent run, from the tasks named by `--from` or
`--asset`. The other partitions keep the parent's records. A partition
outside the parent's selection is refused with
`RERUN_PARTITION_OUTSIDE_PARENT`.

## Backfill partitions

`rflow backfills create FLOW` with a partition selection runs a *campaign*:
one member run per chunk of partitions, run by the target's workers. Here
it refreshes the stale month, and the workers of `rflow run --target local`
run it:

```sh
rflow backfills create report --partition monthly=2026-12 --reprocess stale \
    --name refresh --target local > /dev/null
rflow run --target local > /dev/null 2>&1
rflow backfills show refresh --target local
```

```json title="Output"
{"outcome": {"ended": true, "result": "succeeded"},
 "slices": {"domain": "monthly", "requested": 1, "succeeded": 1, "materialized": 1}}
```

- `--partitions [DOMAIN=]FIRST..LAST`, `--partitions [DOMAIN=]all` or a
  repeated `--partition [DOMAIN=]KEY` choose the partitions. `DOMAIN=` may
  be left out when the flow's outputs use one domain.
- `--reprocess missing` (the default) runs the partitions without a record,
  `stale` the stale ones, `failed` those whose newest campaign member failed
  or was cancelled, and `all` every one. An empty or current partition is
  not run again, and one in progress is passed over.
- `--chunk N` (default 1) puts up to N partitions in one member run, named
  `NAME:KEY` after its first partition.
- `--asset KEY` (repeatable) runs only the tasks that record those assets,
  and judges the status of those assets only.
- The campaign pins the domain's revision when it is created: dynamic keys
  added or retired afterwards are for a new campaign.

`show` counts the partitions requested, how many ran in members `pending`,
`running`, `succeeded`, `failed`, `cancelled` or `skipped`, how many were
`materialized` or `empty`, and the ones not run by status (`not_run`). The
rest of the campaign commands are in [Backfill](../automate/backfills.md).

## Automatic backfill of partitions

A flow whose outputs use one partition domain fills partitions, not ticks,
when its project-file [`backfill:` block](../../reference/project-file.md#automatic-backfill)
is set. Each evaluation examines the partitions after those it already
considered, up to `max-members`, from `lookback` to the last closed window
(for a static or dynamic domain, in member order), and fills the `missing`
ones with a campaign. A partition a scheduled run failed to write is never
filled automatically, and a partition in progress stops the scan until it
ends. `stale` partitions are not refreshed automatically: run them with
`--reprocess stale`, or with a trigger.

## Run partitions when their inputs change

A trigger in the project file's `triggers:` section can watch partitions:
its condition is evaluated once per partition, and it starts one run of its
flow for each partition where it is true, selecting that partition.

```yaml
triggers:
  refresh-report:
    flow: report
    every: 1m
    when:
      any:
        - {asset: "shop:monthly_total", is: missing, partitions: {last: 2}}
        - {asset: "shop:monthly_total", is: stale, partitions: {last: 2}}
```

`partitions:` names the partitions to consider: `latest` (the default for a
time domain), `all`, `{last: N}`, `{range: [FIRST, LAST]}` or
`{keys: [...]}`. `{deps: ASSET, all: materialized}` is true for a partition
when every partition its task reads has a value. A partition whose run is
still open is not requested again, and one whose run failed is requested
again only when its inputs change. `rflow triggers show refresh-report`
counts the partitions that were true, false or unknown, with their reasons;
[Start a flow when something happens](../automate/triggers.md) covers the
rest of a trigger.

## Inspect partitions after a run

The [catalog](../../reference/cli/catalog.md) and the OpenLineage export read
what runs stored and never recompute it. A partitioned asset's
**Partitions** tab names its domain and shows each key, an accepted empty
partition as *completed empty*; in OpenLineage, a partitioned asset is one
dataset whose `rflow_slices` facet lists the partitions written or pinned.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `BACKFILL_INVALID`, exit `2` | a selection a campaign cannot take, such as one key given with `--partitions` | give one key with `--partition`, or a range or `all` with `--partitions` |
| `PARTITION_SELECTION_UNBOUNDED`, exit `2` | `all` over a `multi` domain | give a range whose ends differ in one time dimension |
| a partition stays `stale` | nothing reran the partitions computed from the old record | backfill with `--reprocess stale`, or add a trigger |

## Related

- [Partition assets](partitions.md) and [Read partitioned inputs](partition-inputs.md).
- [Partition domains](../../reference/project-file.md#partition-domains),
  [Triggers](../../reference/project-file.md#triggers) and
  [Automatic backfill](../../reference/project-file.md#automatic-backfill)
  in the project file.
