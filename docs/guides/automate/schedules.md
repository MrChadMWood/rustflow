# Run flows on a schedule
<!-- generated: status schedules streams -->
<!-- end generated: status schedules streams -->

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
[project file reference](../../reference/project-file.md#schedules).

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
| `recent_requests` | the requests the latest evaluations made or found, newest first, with the evaluation that made them, their state, reason, run and outcome; `code` for a [refused selection](#refused-selections) |
| `evaluations` | each evaluation's result and explanation: what it requested, coalesced, missed or skipped, why it stopped, and which requests dispatch then skipped for a refused selection (`refused`) |
| `skipped_ahead` | ticks an operator skipped that the schedule has not reached |
| `requests` | a page of requests by tick key (`--after KEY`, `--limit N`) |
| `waiting` | the outstanding runs (up to `--limit`) whose ready tasks wait, each `{key, run, task, guard, reason, hazard}`: guard `7 budgets` with reason `run_limit` (and `flow`, `active`, `limit`), or guard `9 evidence and order` with `subject` (`previous:STREAM` for an order), `held` and reason `pending`, `unsatisfied`, `no_start_boundary`, `missing` or `unreadable`; `hazard` is `ORDER_WAIT_WITH_RUN_LIMIT` when the run waits for the limit behind a run waiting on its order |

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
| `SCHEDULE_NOT_A_TICK` | the instant is not one of the schedule's ticks (the message names the next one), or lies outside its pinned calendar (the message gives the range; see [run a schedule's history](#run-a-schedules-history)) |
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

## Run a schedule's history

A schedule's timezone offsets are pinned when the project is planned, from
1 January of the current five-year period through fifteen years after it.
An older tick is outside that calendar: a campaign of `rflow backfills
create --schedule S` over it cannot compute its ticks (`rflow backfills
show` reports the failed evaluation, "a backfill tick cannot be computed:"
followed by the same range and remedy), and `rflow run FLOW --schedule S
--tick` and `rflow schedules skip` refuse it with `SCHEDULE_NOT_A_TICK`,
which gives the range:

```text
SCHEDULE_NOT_A_TICK: 2024-03-01T08:00:00Z: outside the pinned calendar horizon of schedule
nightly (2025-01-01T00:00:00Z to 2040-01-01T00:00:00Z); set the schedule's start earlier ...
```

Set the schedule's `start` to the earliest tick you need, quoted, and
apply. The calendar then reaches back to 1 January of that start's
five-year period, and its end stays fifteen years after the current
period's start:

```yaml
schedules:
  nightly:
    flow: orders
    cron: "0 0 * * *"
    timezone: America/Los_Angeles
    start: "2024-01-01T00:00:00Z"
```

```sh
rflow project plan --target prod --out plan.json && rflow project apply plan.json --target prod
rflow backfills create orders --schedule nightly \
    --from 2024-01-01T00:00:00Z --to 2024-04-01T00:00:00Z --target prod
```

`start` is also the schedule's first tick. A new schedule catches up
from it: with `catchup: latest`,
the default, only the latest missed tick runs, and with `all` every tick
since `start` does, so choose the mode before applying an early start. An
applied schedule keeps its cursor, so moving its `start` back only widens
the calendar. A start before 1970 is refused.

The end of the calendar moves when a plan made in a later five-year period
is applied: the plan shows each schedule as an `update`, and until it is
applied `rflow run --target` counts it as a pending change. Ticks within
ten years of the last apply are always inside.

## Schedule partitioned flows

A schedule of a flow whose assets are partitioned
([Partition assets](../data/partitions.md)) says which partitions each tick's run
selects, with `partitions`:

```yaml
schedules:
  hourly-load:
    flow: load          # its asset uses hourly()
    every: 1h
    partitions: previous
```

| `partitions` | The tick at T selects |
| --- | --- |
| `previous` | the time window before the one containing T: the hour that just ended |
| `current` | the window containing T, which is still open |
| `{last: N}` | the N windows before the one containing T (1 to 1000), as one range |
| `{offset: -K}` | the window K before the one containing T (0 to -1000) |
| `all` | for a static or dynamic domain: every member when the run is submitted |

A flow over several domains names each: `partitions: {hourly: previous,
regions: all}`. The request key stays the tick, and the selection is the
run's `context.partitions`, pinned when the run is submitted, as
`--partition` pins it for `rflow run`. `rflow schedules show NAME` lists
each pending request's selection in the evaluation's `partitions`.

A flow whose asset uses a multi domain names a rule for each of its
dimension domains, and the tick's run selects every combination of them:
for `multi(hour=hourly(), region=static(["us", "eu"]))`, `partitions:
{hourly: previous, region: all}` selects the previous hour of each region.
The bare form, or a rule that leaves a dimension out, is refused with
`SCHEDULE_PARTITION_INVALID` naming the missing dimension.

The plan checks the rule against the flow's domains: a partitioned flow's
schedule without `partitions` is refused with
`SCHEDULE_PARTITION_REQUIRED`, and a rule of the wrong kind (`all` for a
time domain, a time rule for a static one), for a domain the flow does not
use, or on an unpartitioned flow with `SCHEDULE_PARTITION_INVALID`.

`current` (and `{offset: 0}`) selects the window still open at the tick,
which is a partition only of an asset that includes open windows
(`include-open`). The plan refuses `current` over any asset the flow
materializes or reads in that domain without it, with
`SCHEDULE_PARTITION_INVALID` naming the asset and `include-open`. Prefer
`previous`, which selects a window that has ended.

With `catchup: all`, missed ticks that select the same partitions are one
group: the latest tick of each group runs and the others are recorded
`skipped` with reason `same_partition`. An hourly schedule over a daily
domain that missed a day runs that day once, not 24 times. The grouping
covers the ticks due at one evaluation: in normal running each tick
evaluates alone, so an hourly schedule with `previous` over a daily domain
runs the previous day every hour. Give such a flow a daily schedule.

### Refused selections

When a run's submission refuses the partition selection of a schedule's
or a sensor's request itself, dispatch records the request `skipped` with
the refusal as its reason and does not try it again: no later state of the
deployment admits that selection. These codes are final:

| Code | Reason recorded | The selection |
| --- | --- | --- |
| `PARTITION_SELECTION_INVALID` | `partition_selection_invalid` | is malformed, or names a domain the flow does not use |
| `PARTITION_SELECTION_REQUIRED` | `partition_selection_required` | selects nothing of a domain the flow needs |
| `PARTITION_SELECTION_TOO_LARGE` | `partition_selection_too_large` | names more keys than one run takes; split it with `rflow backfills` |
| `PARTITION_SELECTION_UNBOUNDED` | `partition_selection_unbounded` | cannot be enumerated (`all` over a multi domain) |
| `PARTITION_RANGE_UNORDERED` | `partition_range_unordered` | is a range over keys with no order, or with its ends reversed |
| `PARTITION_KEY_INVALID` | `partition_key_invalid` | names a key that is not a key of its domain |

`rflow schedules show` and `rflow sensors show` print such a request with
`state: skipped`, the `reason` and the `code`, and the evaluation that
requested it lists it under `refused` (`{key, code}`) in its explanation.
`refused` is read from the requests when the evaluation is shown; the
stored evaluation does not change.

Any other refusal can clear and keeps its behaviour: at the run limit
under `catchup: all` the request stays pending and is tried again ten
seconds later, as it is for an unregistered, retired or conflicting
domain, a binding to apply (`ASSET_PARTITION_CONFLICT`) or a key past the
pinned calendar (`PARTITION_HORIZON`).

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

## Backfill a flow on a deployment

`rflow backfills` runs a registered flow once per member of a range or a key
list on a shared deployment (a project target, `--backend` or `--profile`).
The flow must be applied (`rflow project apply`); the campaign pins the
flow's revision at creation, so a later apply does not change what its
members run. Workers whose roles hold `automation` (the default) admit the
members; nothing else has to run.

```text
rflow backfills create orders --every 1h --from 2026-12-01 --to 2026-12-08 --target prod
rflow backfills create orders --schedule nightly --from 2026-11-01 --to 2026-12-01 \
    --reprocess failed --max-active 8 --target prod
rflow backfills create orders --keys days.txt --order sequential --target prod
rflow backfills create orders --partitions 2026-11-01..2026-11-30 --chunk 7 --target prod
rflow backfills list --target prod
rflow backfills show orders.bf-3f9a1c0e2b7d --target prod
rflow backfills wait orders.bf-3f9a1c0e2b7d --target prod
```

- A range is `[--from, --to)`, each a `YYYY-MM-DD` date or an RFC 3339 UTC
  instant; `--schedule S` takes the ticks of the flow's schedule S, `--every`
  aligned instants. `--keys FILE` lists one key per line (`#` starts a
  comment). Each member is the run `NAME:KEY`; a body reads its key with
  `rflow.local.run_context().key`. For a flow with ordered tasks the keys
  are admitted by position, and a key that is not a position of each
  ordered task is refused `BACKFILL_KEY_UNORDERED` (see
  [ordering](../../reference/project-file.md)).
- `--partitions [DOMAIN=]FIRST..LAST|all` or `--partition KEY` runs a
  partitioned flow over partitions instead, `--chunk N` per run; see
  [backfill partitions](../data/partitions.md#backfill-partitions).
- `--reprocess missing` (the default) skips keys that already succeeded
  under the schedule or an earlier backfill of the flow and passes over the
  ones that failed or are still running; `failed` re-runs the failed keys;
  `all` runs every member.
- At most `--max-active` members (default 4) run at once, `--batch` are
  admitted per step. `--order sequential` runs one at a time; after a
  failure `--on-failure wait` (default) stops, `skip` goes on, `fail` ends
  the campaign recording the rest `predecessor_failed`.
- The same command again replays; the default name is derived from the
  options, so use `--name` to start a second campaign with the same ones.
  `list` shows each campaign's state, `started_by` and progress; `show` adds
  coverage counts (pending, running, succeeded, failed, cancelled, skipped by
  reason) and a page of members.
- `pause NAME` stops admission (running members finish), `resume NAME`
  restarts it, `cancel NAME --reason TEXT [--runs]` ends the campaign,
  records pending members `cancelled` and, with `--runs`, cancels the
  running ones. Admitted members and their runs are kept.
- `repair NAME KEY` re-runs a failed member as a linked rerun of its run;
  the members waiting behind it then go on.
- `wait NAME` works the deployment like `rflow run --target T` until the
  campaign ends (worker options such as `--max-wall` apply). A member's
  end makes the campaign due at once, so a sequential campaign's next
  member starts in the same pass; between passes it sleeps only until a
  stored due time, such as a member's retry. It prints the worker's events
  and a last `backfill` line with the outcome and coverage, which `show`
  also reports as `outcome`. Exit 0: completed, every member succeeded or
  was passed over; 1 `BACKFILL_FAILED`: completed with a failed, cancelled
  or `predecessor_failed` member; 4 `BACKFILL_BLOCKED`: waits for an
  operator (behind a failed member, paused, unsealed, or held work); 5
  `BACKFILL_CANCELLED`; 6 `BACKFILL_ACTIVE`: still running when the worker
  stopped, for example at `--max-wall`. Use it in a script instead of
  polling `show`:

  ```text
  rflow backfills create orders --keys days.txt --order sequential --name dec --target prod
  rflow backfills wait dec --target prod --max-wall 2h
  ```
- A member whose worker was lost is held like any task (see
  [held tasks](../run/held-task.md)); the campaign never passes it, and
  `rflow recovery` resolves it.
- A member of an ordered flow waits for its stream's earlier position like
  any run, whoever started that one; `show` lists it under `waiting` with
  the order and its reason (`held: true` while the earlier position is
  held).

## Operate ordered streams

An ordered task (see [ordered tasks and
gates](../../reference/project-file.md#ordered-tasks-and-gates)) runs a position
only after the position before it shows the evidence it requires. When a
run waits on its stream, `rflow streams` says why and what to do:

```text
rflow streams list --waiting --target prod
rflow streams show asset:sales:daily --after 2026-12-01T00:00:00Z --target prod
```

`list` prints each stream's `start`, its `latest` unit with facts, and how
many unfinished tasks occupy it (`live`) and can be claimed now (`ready`).
`show` prints a page of units in position order (`--after` is exclusive,
`--to` inclusive, `--limit` up to 256): each unit's facts, the commit and
run that own them, and the unfinished tasks on it with the order verdict a
claim would see (`gate.reason`) and a `next` step. A position is a unit key
(`20261201T000000Z`), the UTC instant of its tick, or a date (its midnight
UTC). `rflow inspect --run-id RUN --attempts` shows an ordered task's
`order` (its stream units) and `gate_decisions`, each retained decision
with the evidence it was decided on.

| `gate.reason` | The run waits because | Do |
| --- | --- | --- |
| `no_start_boundary` | the stream has no start | `rflow streams start STREAM --at POSITION` |
| `missing` | nobody requested the position before | run it (`rflow run --target T FLOW --schedule NAME --tick INSTANT`, or a backfill), or pass it |
| `unsatisfied` | the position before ended without the required facts | repair it (`rflow rerun --parent RUN`), or pass it |
| `pending` | the position before has not finished | wait; with `held: true` it is held: resolve the hold (`rflow recovery list`) or pass it |

Two operator marks change a stream. Each needs `--actor NAME` and `--reason
TEXT`, is recorded with the stream (`streams show` prints every mark) and
wakes the runs waiting on it:

```text
rflow streams start asset:sales:daily --at 2026-12-01 --actor alice \
    --reason "first day with complete source data" --target prod
rflow streams pass asset:sales:daily 2026-12-07T00:00:00Z --actor alice \
    --reason "source outage; restated by hand" --target prod
```

- `start` sets the stream's first position, the one that needs no
  predecessor, and creates the stream when nothing has. It is how a stream
  without a start begins, and how you move a start an apply stored.
  Repeating the start in effect replays; repeating one a later start
  superseded is refused (`ORDER_MARK_SUPERSEDED`): give a new reason.
- `pass` marks one unit `passed`: it satisfies every successor's
  requirement, whatever its runs did, and keeps their evidence and
  decisions. A unit nobody requested (a gap) is created. A unit is passed
  once: the identical pass replays, another is refused
  (`ORDER_UNIT_PASSED`). A later success of the unit keeps the mark beside
  its facts. Passing a unit of a stream with no row is refused
  (`ORDER_STREAM_UNKNOWN`).

A mark only answers the order: a successor still waits for another run's
write scope, a consumed once admission or a hold, as any task does. A
recovery evaluator cannot mark (`RESOLUTION_ACTOR_RESERVED`). Reading
streams needs the deployment's read role; a mark writes, so it needs a
login that may write (the runtime role, or the schema owner).
`rflow.local.streams`, `stream`, `set_stream_start`, `pass_unit` and
`decisions` do the same from Python.
