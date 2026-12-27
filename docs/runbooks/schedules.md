# Run flows on a schedule

A schedule starts a run of one flow at the times it names. You declare it in
`rflow_project.yml`, apply the project, and the deployment's workers do the
rest: each worker that holds the `automation` role (every worker does by
default) evaluates the schedules that are due, records a request for each
tick and starts the tick's run.

Each tick runs at most once, whichever worker gets to it first. Nothing else
runs in the background: if no worker runs, no schedule moves, and the ticks
it missed are caught up by the rule you chose.

## Declare a schedule

```yaml title="rflow_project.yml"
version: 1
name: sales
default-target: prod
targets:
  prod:
    backend: {postgres: {url: "postgresql://rflow@db/sales"}}
schedules:
  nightly:
    flow: orders
    cron: "30 2 * * *"
    timezone: Europe/Berlin
  quarter-hour:
    flow: load
    every: 15m
    catchup: all
    max-backlog: 8
```

`cron` takes five numeric fields (minute, hour, day of month, month, day of
week) and is read in `timezone`. `every` is a fixed interval on UTC, aligned
to multiples of it since the Unix epoch, so `every: 15m` ticks at :00, :15,
:30 and :45. Every field and its default is listed in the
[project file reference](../formats/project-file.md#schedules).

See the next ticks before you apply anything:

```sh
rflow project show --next 5
```

```text
next ticks (UTC, then the schedule's timezone):
  nightly (Europe/Berlin)
    2027-03-27T01:30:00Z  2027-03-27T02:30:00+01:00
    2027-03-28T01:00:00Z  2027-03-28T03:00:00+02:00  (gap: 2027-03-28T02:30:00 does not exist; fires at the end of the gap)
    2027-03-29T00:30:00Z  2027-03-29T02:30:00+02:00
```

A cron expression the engine cannot evaluate is refused here with
`AUTOMATION_CRON` and its line, before any plan.

## Apply it

```sh
rflow project plan --target prod --out plan.json
rflow project apply plan.json
```

The plan shows `create schedule nightly` and pins the timezone: it compiles
the zone's UTC offsets for fifteen years from 1 January of the current
five-year period (2025, 2030, ...) into the plan. Applied, the schedule is
`active` and due at once, and its first tick is the first after the apply,
or after `start` if you set one. A `start` beyond the pinned period is
refused with `AUTOMATION_START`; any start within about ten years of the
plan fits.

Changing a schedule and applying again keeps its position: ticks it already
decided stay decided. Removing it from the file retires it; declaring it
again later starts it from that apply, with nothing caught up for the time
it was retired.

## Run a worker

The single scheduled-job command runs a worker that evaluates due
schedules, runs their ticks and exits once nothing is left:

```sh
rflow run --target prod
```

Without a flow name it starts no run of its own. Run it from your scheduler
(cron, a Kubernetes CronJob, a CI timer) every few minutes: each run picks
up the ticks that came due since the last one. A long-running
`rflow worker` on the same deployment does the same continuously. A worker
started with `--role tasks` (without `automation`) leaves schedules alone.

## Inspect a schedule

```sh
rflow schedules list --target prod
rflow schedules show nightly --target prod --next 5
```

`list` prints each schedule's state, flow, cursor (the instant it was
evaluated through), next due time and last result. `show` adds:

| Field | What it holds |
| --- | --- |
| `next_ticks` | the next ticks, each `{at, key, rule, local, offset_s}`; `rule` is `exact`, `civil_gap` (with `named`, the local time that does not exist) or `civil_fold`; `skipped` when an operator skipped it ahead |
| `recent_requests` | the requests the latest evaluations made or found, newest first, with their state, run and outcome |
| `evaluations` | each evaluation's result and explanation: what it requested, coalesced, missed or skipped, and why it stopped |
| `skipped_ahead` | ticks an operator skipped that the schedule has not reached |
| `requests` | a page of requests by tick key (`--after KEY`, `--limit N`) |

The run of a tick is `NAME:KEY`, for example `nightly:20270327T013000Z`;
inspect it with `rflow deploy inspect --run-id nightly:20270327T013000Z
--target prod`. A command without `--target`, `--backend` or `--profile`
is refused with `DEPLOYMENT_REQUIRED`.

## Pause and resume

```sh
rflow schedules pause nightly --target prod
rflow schedules resume nightly --target prod
```

A paused schedule is not evaluated. Requests it already made still run.
Resumed, it is due at once and evaluates from where it stopped, so the
ticks it missed while paused follow its catch-up mode (below). Pausing a
paused schedule changes nothing (`"changed": false`).

If the project file sets `paused: false` (or `true`), the project owns the
state: after an operator pause the next plan shows

```text
drifted schedule nightly (an operator left it paused; the project sets active)
```

and applying that plan resumes it. Leave `paused` out of the file to keep
pausing an operator decision. A drifted schedule does not make `rflow run
--target` refuse.

## Skip a tick

```sh
rflow schedules skip nightly --target prod --at 2027-04-01T00:30:00Z \
  --reason "warehouse maintenance"
```

`--at` is the tick's UTC time or its key (`20270401T003000Z`). The tick is
recorded as skipped by an operator, with your reason, and never runs. Use it
ahead of time, or for a missed tick the schedule has not reached yet.
Retention keeps the skip until the schedule reaches its tick
(`rflow retention explain-automation` gives `kind_rule`).
Skipping the same tick again changes nothing. Refusals:

| Code | Meaning |
| --- | --- |
| `SCHEDULE_NOT_A_TICK` | the instant is not one of the schedule's ticks; the message names the next one |
| `SCHEDULE_TICK_DISPATCHED` | the tick's run already started; cancel the run instead |
| `SCHEDULE_TICK_REQUESTED` | the tick is requested and about to start; cancel its run once it exists, or pause the schedule |
| `SCHEDULE_TICK_PASSED` | the schedule already decided the tick (coalesced, missed or skipped): it never runs |

## Catch up after downtime

When no worker ran for a while, the next evaluation finds the ticks it
missed. `catchup` decides what happens to them:

| `catchup` | Missed ticks |
| --- | --- |
| `latest` (default) | the latest one runs; the others are coalesced into it (its context's `interval` covers them) |
| `all` | every one runs, oldest first, at most `max-backlog` outstanding at a time; the rest wait until runs finish |
| `none` | none runs; they are recorded as missed and the next tick runs on time |

`start-deadline: 2h` records any tick evaluated more than two hours after
its time as `missed_deadline` instead of running it, whatever the mode. With
`catchup: {mode: all, order: sequential}` a tick starts only after the
previous tick's run finished, and `on-failure` says what a failed one does
to the ticks after it. Backfilling ranges a schedule never covered is a
separate operation, not a catch-up mode.

## Daylight saving time

A `cron` schedule follows the wall clock of its `timezone`:

- in a spring gap (02:30 does not exist when clocks jump from 02:00 to
  03:00) the tick fires once, at the end of the gap, with rule `civil_gap`;
- in an autumn fold (02:30 happens twice) the tick fires once, at the first
  occurrence, with rule `civil_fold`.

So a daily 02:30 runs exactly once each civil day. An `every` schedule is
on UTC and ignores the change. The offsets come from the plan's pinned
table, not the worker's host, so every worker computes the same ticks. A
new tzdata release changes a schedule only when you plan and apply again,
and only if it moves an offset inside the pinned period.
