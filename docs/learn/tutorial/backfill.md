# 9. Backfill past dates

In this step the total is split by day. Each day is a *partition* of the
asset, a run fills the partitions it is given, and a *backfill* fills a range
of them.

## Before you start

You need the project from [step 8](schedule.md).

## Write it

Replace `flows/orders.py`:

```python title="flows/orders.py" hl_lines="5 7-11 34 36-39 43-46"
--8<-- "examples/tutorial/09-backfill/orders.py"
```

- `partitions=daily()` gives the asset one partition per day, keyed
  `YYYY-MM-DD`, from `start` on.
- `partition_keys(daily_total)` is the list of days this run was asked for.
  `paid_total` returns one total per day.
- `report` receives the totals as a dictionary of day to value.

The schedule must now say which day each tick fills. Add one line to
`rflow_project.yml`:

```yaml title="rflow_project.yml" hl_lines="13"
--8<-- "examples/tutorial/09-backfill/rflow_project.yml"
```

`previous` is the day that ended before the tick: the 02:00 run on 4
December fills 3 December.

```sh
rflow project plan --target local --out plan.json
rflow project apply plan.json
```

```text title="Output"
update flow orders
  revision: … -> …  (derived, flows/orders.py)
update schedule nightly (now active)
  partitions: null -> "previous"  (explicit, rflow_project.yml:13)
create partition_domain daily
create asset_partition orders:daily_total (domain daily)
4 changes; plan written to plan.json
applied generation 4 (4 changes)
```

## Run one day

```sh
rflow run --target local orders --partition 2026-12-01 > /dev/null
cat out/report-2026-12-01.txt
```

```text title="Output"
Paid orders on 2026-12-01: 40.00
```

## Backfill a range

The export has orders for three days. Ask for all three:

```sh
rflow backfills create orders --partitions 2026-12-01..2026-12-03 --name december --target local
```

```json title="Output"
{
  "created": true,
  "backfill": {"name": "december", "flow": "orders", "state": "active"}
}
```

That only records the request. Any worker of the target carries it out;
`rflow backfills wait` is a worker that stops when the backfill ends:

```sh
rflow backfills wait december --target local | tail -n 1
```

```json title="Output"
{
  "event": "backfill",
  "backfill": "december",
  "state": "completed",
  "outcome": {"ended": true, "result": "succeeded"},
  "coverage": {"requests": 2, "succeeded": 2, "failed": 0, "materialized": 2}
}
```

```sh
cat out/report-2026-12-0*.txt
```

```text title="Output"
Paid orders on 2026-12-01: 40.00
Paid orders on 2026-12-02: 40.00
Paid orders on 2026-12-03: 21.00
```

## What happened

The backfill covered three days and made two runs. 1 December already had
a value from the run you started by hand, so the backfill passed it over.
That is the default, `--reprocess missing`. Each remaining day became one
run, named after the backfill and its day:

```sh
rflow runs list --target local --flow orders --newest --limit 2
```

```json title="Output"
{
  "runs": [
    {"run": "december:2026-12-03", "state": "succeeded",
     "context": {"kind": "backfill", "partitions": {"daily": {"keys": ["2026-12-03"]}}}},
    {"run": "december:2026-12-02", "state": "succeeded"}
  ]
}
```

RustFlow now knows which days of `orders:daily_total` exist and which run
made each one. The nightly schedule adds a day every night, and a backfill
fills any gap.

!!! tip

    A backfill over years of days runs a few members at a time
    (`--max-active`, default 4), can be paused and resumed, and continues
    after a crash. See
    [Run flows on a schedule](../../guides/automate/schedules.md#backfill-a-flow-on-a-deployment).

## Recap

- `partitions=daily()` splits an asset by day. Other domains split by hour,
  week, month, a fixed list or keys you add.
- `--partition KEY` runs one partition. A schedule's `partitions` rule
  picks the partition of each tick.
- `rflow backfills create` fills a range and skips what is already there.

## Next

One machine did all of this. In [10. Share the work](shared.md) two workers
share a PostgreSQL database.
