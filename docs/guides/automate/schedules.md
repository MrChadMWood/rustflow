# Run flows on a schedule
<!-- generated: status schedules streams -->
<!-- end generated: status schedules streams -->

A *schedule* starts a run of one flow at the times it names, by a cron
expression in a timezone or a fixed interval. Declare one when a flow
should run by the clock; every worker of the target evaluates the due
schedules, so no separate scheduler process runs.

## Example

This project runs `orders` at 02:30 every night, Berlin time. `start` is in
the past, so that ticks are already due:

```yaml title="rflow_project.yml"
--8<-- "examples/guides/schedules/rflow_project.yml"
```

```python title="flows/orders.py"
--8<-- "examples/guides/schedules/flows/orders.py"
```

See the next ticks before you apply anything. The command works offline:

```sh
rflow project show --next 3 | tail -n 5
```

```text title="Output"
next ticks (UTC, then the schedule's timezone):
  nightly (Europe/Berlin)
    …Z  …
    …Z  …
    …Z  …
```

Apply the project and run the target's one command. It names no flow: it
starts the runs of the due ticks, works on them and exits.

```sh
rflow run --target local --apply 2> /dev/null | tail -n 1
```

```json title="Output"
{"event": "exited", "exit": "idle", "automation": {"requested": 1, "dispatched": 1},
 "runs": {"succeeded": 1, "failed": 0}}
```

A month of ticks was due and one run ran: by default, `catchup: latest`
runs the latest missed tick and coalesces the ones before it. Run the same
command from cron or any scheduler every few minutes, and each invocation
picks up the ticks that came due since the last one:

```text
*/5 * * * * cd /srv/shop && rflow run --target local
```

Each tick runs at most once, whichever worker reaches it first. A long-running
`rflow worker` does the same continuously; a worker started with
`--role tasks`, without `automation`, leaves schedules alone.

## Inspect a schedule

```sh
rflow schedules list --target local
```

```json title="Output"
{"schedules": [{"name": "nightly", "flow": "orders", "kind": "schedule",
                "state": "active", "last_result": "requested",
                "flow_runs": {"open_holds": 0, "unfinished": 0}}]}
```

`rflow schedules show nightly --target local --next 5` adds the next ticks,
the recent requests with their runs and outcomes, and each evaluation's
explanation. A tick's run is `NAME:KEY`, such as
`nightly:20270101T013000Z`.

## Pause, resume and skip

```sh
rflow schedules pause nightly --target local
```

```json title="Output"
{"changed": true, "schedule": {"name": "nightly", "state": "paused"}}
```

A paused schedule is not evaluated; requests it already made still run.
`rflow schedules resume nightly --target local` makes it due at once, and the
ticks it missed follow its catch-up mode. To leave out one tick, skip it
with a reason. `--at` takes the tick's UTC time or its key, here read from
`next_ticks`:

```sh
rflow schedules resume nightly --target local > /dev/null
TICK=$(rflow schedules show nightly --target local --next 1 | python -c 'import json, sys; print(json.load(sys.stdin)["next_ticks"][0]["key"])')
rflow schedules skip nightly --target local --at "$TICK" --reason "warehouse maintenance"
```

```json title="Output"
{"replayed": false, "schedule": "nightly",
 "request": {"state": "skipped", "reason": "operator", "run": null}}
```

## Run one tick by hand

Start the run of one tick, for example to fill in a night the schedule
never covered. The run gets the tick's context, as a scheduled run does:

```sh
rflow run --target local orders --schedule nightly --tick 2026-12-15T01:30:00Z > /dev/null
rflow runs list --target local --flow orders --newest --limit 1
```

```json title="Output"
{"runs": [{"flow": "orders", "state": "succeeded",
           "context": {"schedule": "nightly", "key": "20261215T013000Z"}}]}
```

For many ticks at once, use a [backfill](backfills.md).

## Choose how missed ticks catch up

When no worker ran for a while, the next evaluation finds the missed ticks.
`catchup` decides what happens to them:

| `catchup` | Missed ticks |
| --- | --- |
| `latest` (default) | the latest runs; the others are coalesced into it |
| `all` | every one runs, oldest first, at most `max-backlog` outstanding |
| `none` | none runs; they are recorded as missed |

`start-deadline: 2h` records a tick evaluated more than two hours late as
`missed_deadline` instead of running it. `catchup: {mode: all, order:
sequential}` starts a tick only after the previous tick's run finished.

## Use an interval instead of cron

`every` is a fixed interval on UTC, aligned to multiples of it since the
Unix epoch, so `every: 15m` ticks at :00, :15, :30 and :45:

```yaml
schedules:
  quarter-hour:
    flow: orders
    every: 15m
    catchup: none
```

## Daylight saving time

A `cron` schedule follows its timezone's wall clock. In a spring gap (02:30
does not exist) the tick fires once, at the end of the gap, with rule
`civil_gap`; in an autumn fold (02:30 happens twice) it fires once, at the
first occurrence, with rule `civil_fold`. The plan pins the zone's offsets
from 1 January of the current five-year period for fifteen years, so every
worker computes the same ticks whatever its host's tzdata.

## Select partitions for each tick

A schedule of a [partitioned flow](../data/partitions.md) says which
partitions each tick's run selects, with `partitions: previous` (the window
before the tick's), `current`, `{last: N}`, `{offset: -K}` or, for a static
or dynamic domain, `all`. A flow over several domains names each:
`partitions: {hourly: previous, regions: all}`. Without `partitions` the
plan refuses it with `SCHEDULE_PARTITION_REQUIRED`, and with a rule that
does not fit the domain with `SCHEDULE_PARTITION_INVALID`.

With `catchup: all`, missed ticks that select the same partitions run once,
as the latest of them; the others are `skipped` with reason
`same_partition`. A request whose selection the run refuses outright, such
as `PARTITION_SELECTION_TOO_LARGE`, is recorded `skipped` with that code
and never tried again; `rflow schedules show` prints it.

## What can go wrong

| Message | Cause | Do |
| --- | --- | --- |
| `AUTOMATION_CRON` | a cron expression the engine cannot evaluate | Use five numeric fields. |
| `AUTOMATION_START` | a `start` outside the pinned calendar | Choose a start within about ten years of the plan. |
| `SCHEDULE_NOT_A_TICK` | the instant is not one of the schedule's ticks, or is outside its pinned calendar | Use a time from `next_ticks`; set `start` earlier for older ticks. |
| `SCHEDULE_TICK_DISPATCHED` | the tick's run already started | Cancel the run instead. |
| `SCHEDULE_TICK_PASSED` | the schedule already decided the tick | Nothing: it never runs. |
| `DEPLOYMENT_REQUIRED` | no `--target`, `--backend` or `--profile` | Name the target. |

Removing a schedule from the project retires it; declaring it again starts it
from that apply, with nothing caught up for the time it was retired.

## Related

- [Project file: Schedules](../../reference/project-file.md#schedules) lists
  every field and its default.
- [Backfill](backfills.md) runs a range of past ticks or partitions.
- [Runtime errors](../../reference/runtime-errors.md) lists every refused
  partition selection.
- [Ordered tasks and gates](../../reference/project-file.md#ordered-tasks-and-gates)
  run one position at a time, in order.
- [8. Run it on a schedule](../../learn/tutorial/schedule.md) is the
  tutorial step.
