# 8. Run it on a schedule

In this step the flow gets a schedule. Nothing in RustFlow runs in the
background: one command, run by cron or any other scheduler, starts what is
due and exits.

## Before you start

You need the project from [step 7](project.md).

## Write it

Add a schedule to `rflow_project.yml`:

```yaml title="rflow_project.yml" hl_lines="7-12"
--8<-- "examples/tutorial/08-schedule/rflow_project.yml"
```

`nightly` starts a run of `orders` at 02:00 every night, Berlin time.
`start` is in the past on purpose, so that a tick is already due and you do
not have to wait until tonight.

Plan and apply the change:

```sh
rflow project plan --target local --out plan.json
rflow project apply plan.json
```

```text title="Output"
create schedule nightly
1 changes; plan written to plan.json
applied generation 3 (1 changes)
```

## Run it

Run the scheduled command. It names the target and no flow:

```sh
rflow run --target local
```

```json title="Output"
{"event": "registered"}
{"event": "exited", "exit": "idle",
 "automation": {"requested": 1, "dispatched": 1},
 "claimed": 3, "succeeded": 3,
 "runs": {"succeeded": 1, "failed": 0}}
```

`automation` says that one tick was requested and its run started. The
worker then ran the run's three tasks. The run is named after its schedule
and its tick:

```sh
rflow runs list --target local --newest --limit 1
```

```json title="Output"
{
  "runs": [
    {"run": "nightly:…", "flow": "orders", "state": "succeeded",
     "context": {"kind": "schedule", "automation": "nightly"}}
  ]
}
```

Run the command again. No tick is due, so it does nothing and exits `0`:

```sh
rflow run --target local
```

```json title="Output"
{"event": "exited", "exit": "no_work", "claimed": 0}
```

## What happened

`rflow run --target local` is the whole scheduler. Each time it runs, it
works on unfinished runs, starts the runs of the ticks that are due, works
on those, and exits. To put the project into production on one machine, run
that command every few minutes:

```text
*/5 * * * * cd /srv/shop && rflow run --target local
```

There is no daemon to keep alive and no web server to secure. If the
machine is off at 02:00, the next run of the command finds the missed tick.

The schedule had a month of missed ticks, from its `start` until now, and
ran one run. That is the default, `catchup: latest`: the latest missed
tick runs and stands for the ones before it. `catchup: all` runs each one,
and `catchup: none` runs none.

!!! note

    When the command should not exit, for example in a container that must
    stay up, run `rflow worker --target local` instead. It does the same
    work in a loop.

## Recap

- A schedule is a few lines in `rflow_project.yml`, applied like any
  change.
- `rflow run --target T`, run regularly, starts due runs and finishes
  unfinished ones. Each tick runs at most once.
- Missed ticks are caught up by the schedule's `catchup` rule.

## Next

The schedule covers the nights to come. In
[9. Backfill past dates](backfill.md) you fill in the days before it.
