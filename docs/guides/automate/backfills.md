# Backfill

A *backfill* runs an applied flow once for each member of a set: a list of
keys, the ticks of a schedule over a date range, or a range of partitions.
Use one to fill in history, to load one run per customer or region, or to
repair the members that failed.

## Example

This project's flow loads the orders of one region. A backfill member's
key reaches the task through `run_context().key`:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/backfills/rflow_project.yml"
```

```python title="flows/orders.py"
--8<-- "examples/guides/backfills/flows/orders.py"
```

```text title="regions.txt"
--8<-- "examples/guides/backfills/regions.txt"
```

Two regions have their orders file; `apac` does not yet. Apply the project
and create the campaign:

```sh
echo "1250 830" > orders-us.csv
echo "4100" > orders-eu.csv
rflow run --target local --apply 2> /dev/null > /dev/null
rflow backfills create orders --keys regions.txt --name regions --target local
```

```json title="Output"
{"created": true, "members_written": 3,
 "backfill": {"name": "regions", "flow": "orders", "state": "active",
              "started_by": "operator"}}
```

The campaign pins the flow's revision, so a later apply does not change what
its members run. Each member is the run `regions:KEY`. Work the target until
the campaign ends:

```sh
rflow backfills wait regions --target local > /dev/null
```

```text title="Standard error, exit status 1"
rflow: BACKFILL_FAILED: backfill regions completed with a failed, cancelled or skipped-behind-a-failure member; see `rflow backfills show regions --target local`
```

`wait` works like `rflow run --target local` until the campaign ends, prints
the worker's events and a last `backfill` line, and exits 1 because one
member failed. `show` reports the outcome and the coverage:

```sh
rflow backfills show regions --target local
```

```json title="Output"
{"outcome": {"ended": true, "result": "failed"},
 "coverage": {"requests": 3, "succeeded": 2, "failed": 1}}
```

## Repair a failed member

Fix the cause, then rerun the failed member. The repair is a linked rerun of
the member's run, `regions:apac.r1`:

```sh
echo "990" > orders-apac.csv
rflow backfills repair regions apac --target local
```

```json title="Output"
{"backfill": "regions", "key": "apac", "parent": "regions:apac",
 "run": "regions:apac.r1", "replayed": false}
```

```sh
rflow backfills wait regions --target local | tail -n 1
```

```json title="Output"
{"event": "backfill", "backfill": "regions", "state": "completed",
 "outcome": {"ended": true, "result": "succeeded"},
 "coverage": {"requests": 3, "succeeded": 3, "failed": 0}}
```

## Choose the members

Besides `--keys FILE` (one key per line, `#` starts a comment), a campaign
takes a range `[--from, --to)` of `YYYY-MM-DD` dates or UTC instants, over
the ticks of one of the flow's schedules or over aligned instants:

```text
rflow backfills create orders --schedule nightly --from 2026-12-01 --to 2026-12-08 --target prod
rflow backfills create orders --every 1h --from 2026-12-01 --to 2026-12-02 --target prod
rflow backfills create orders --partitions 2026-11-01..2026-11-30 --chunk 7 --target prod
```

`--partitions` runs a partitioned flow over its partitions, `--chunk N` per
run; see [Partition assets](../data/partitions.md). A schedule's range
is limited to its pinned calendar; set the schedule's `start` earlier to
reach older ticks.

## Skip what already ran

`--reprocess missing`, the default, passes over keys that already succeeded
under the schedule or an earlier backfill of the flow, and reports them as
`skipped: already_succeeded`. `failed` runs the failed keys again, and `all`
runs every member. Creating the same campaign again replays it; give
`--name` to start a second one with the same options.

## Pace and order a campaign

- `--max-active N` (default 4) bounds the members running at once.
- `--order sequential` runs one member at a time, oldest first. After a
  failure, `--on-failure wait` (the default) stops, `skip` goes on, and
  `fail` ends the campaign.
- `rflow backfills pause NAME` stops admission; running members finish.
  `resume NAME` restarts it, and `cancel NAME --reason TEXT [--runs]` ends
  the campaign.

## Fill gaps automatically

A flow can opt in to automatic backfill of its schedule's gaps: the ticks
the schedule passed without running, within a lookback window.

```yaml
flows:
  settings:
    orders:
      backfill:
        lookback: 30d
        max-active: 2
```

Each schedule of the flow then gets a policy `SCHEDULE.fill` that starts a
campaign over the gaps it finds. A tick that ran, even one that failed, is
never a gap. See
[Automatic backfill](../../reference/project-file.md#automatic-backfill).

## What can go wrong

`rflow backfills wait` exits with the campaign's outcome:

| Exit | Code | Meaning | Do |
| --- | --- | --- | --- |
| 0 | | every member succeeded or was passed over | |
| 1 | `BACKFILL_FAILED` | a member failed, was cancelled or was skipped behind a failure | `show`, fix, then `repair NAME KEY` |
| 4 | `BACKFILL_BLOCKED` | it waits for you: behind a failed member, paused, or on a held task | `show`; `resume`, `repair` or resolve the hold |
| 5 | `BACKFILL_CANCELLED` | the campaign was cancelled | |
| 6 | `BACKFILL_ACTIVE` | the worker stopped first, for example at `--max-wall` | Run `wait` again. |

A member whose worker was lost is [held](../run/held-task.md) like any task;
the campaign never passes it.

## Related

- [9. Backfill past dates](../../learn/tutorial/backfill.md) backfills a
  partitioned asset in the tutorial.
- [Run flows on a schedule](schedules.md) covers the ticks a backfill
  fills in.
- [Rerun selected tasks](../run/rerun.md) explains the linked rerun behind
  `repair`.
