# Keep and remove old runs, values and artifacts
<!-- generated: status retention -->
<!-- end generated: status retention -->

A shared deployment keeps every run until its project says otherwise. Set
`retention.runs` in `rflow_project.yml`, apply it with `rflow project apply`,
and the deployment's workers remove the finished runs the policy no longer
keeps. Each removed run leaves a small **tombstone**, so its id still answers
and is never reused.

On a SQLite target nothing is removed on its own: run `rflow maintenance run`
when you want to clean up (see [Clean up a local deployment](#clean-up-a-local-deployment)).

## Set a policy

```yaml title="rflow_project.yml"
retention:
  runs:
    keep-for: 30d
    keep-last: 20
    failed:
      keep-for: 90d
maintenance:
  max-items: 1000
```

```sh
rflow project plan --target prod --out plan.json
rflow project apply plan.json
```

The rules are a union: a finished run stays while **any** rule you set keeps
it.

| Rule | Keeps |
| --- | --- |
| `keep-for` | every finished run younger than this age, counted from when it finished |
| `keep-last` | the newest N finished runs of the same flow (of the same plan revision for a plan submitted without a flow name) |
| `failed.keep-for` | a failed run younger than this age |

Only the rules written in the file count. A run that no rule you set
applies to stays, so with no `retention.runs` at all nothing is ever removed,
and `keep-for: forever` keeps every run. Loosening the policy and applying it
again takes effect before the next removal step: a run the new policy keeps is
not removed, even if a worker had already started the job.

## Runs that are always kept

Whatever the policy says, a run stays while it has:

| Reason | Meaning |
| --- | --- |
| `unfinished_task` | a task that can still run or finish |
| `held_task` | a task held for an operator ([Resolve a held task](../run/held-task.md)) |
| `deferred_task` | a deferred task waiting to resume |
| `open_hold` | an open hold on one of its tasks |
| `active_reservation` | a write-scope reservation that is not released |
| `pinned` | an operator pin (below) |
| `linked_rerun` | a retained rerun that names it as parent or uses one of its results |
| `unexported_history` | the run's history not yet archived, while a history destination is declared (below) |
| `unemitted_lineage` | the run's last OpenLineage event not yet acknowledged, while run events are emitted to a lineage destination |
| `automation_evaluator` | a sensor names it as its latest evaluation run |
| `current_record` | it holds the newest record of an asset slice, so removing it would make the slice look missing |
| `pending_consumer` | an unfinished run pinned an input slice to one of its records |
| `unconsumed` | one of its records is a version a consumer (`ASSET.unconsumed()`) has not confirmed or skipped yet ([Consumers](#consumers)) |

A run kept by a policy rule shows `keep_for`, `keep_last` or
`failed_keep_for`, and a run no set rule covers shows `no_rule`.

## See why a run is kept

```sh
rflow retention explain --profile team.json --json
rflow retention explain r-2026-12-01 --profile team.json --json
```

```json
{"version":1,"now_ms":…,"policy":{"keep_for_ms":null,"keep_last":2,"failed_keep_for_ms":null,"active":true,…},
 "runs":[{"run":"r-2026-12-01","flow":"daily","state":"kept","kept":true,"reasons":["pinned"],…}],"next":null}
```

Each run's `state` is `kept`, `due` (the next step will remove it),
`expiring` (being removed) or `removed`, with the reasons that decided it. An
expiring or removed run also shows its `tombstone`. Without a run id the
command pages through every run; pass `--after RUN` with the previous
answer's `next`, and `--limit N` for a smaller page.

## Pin a run

```sh
rflow retention pin r-2026-12-01 --reason "audit 2027-Q1" --profile team.json
rflow retention unpin r-2026-12-01 --profile team.json
```

A pinned run is kept until it is unpinned. A removed run cannot be pinned
(`RUN_EXPIRED`), and an unknown one is refused with `RUN_NOT_FOUND`.

## Consumers

A version of an asset that a consumer port (`ASSET.unconsumed()`) has not
consumed is kept, with its run, for reason `unconsumed`, however old it is
and whatever the rules say: the consumer would otherwise lose data it has
not read. A version stops counting once the consumer confirms it (its load
succeeded) or skips it. Nothing expires one on its own. To let versions go
that will never be loaded, skip them; the skipped rows are the record of
the gap:

```sh
rflow consumers pending load.apply.batches --target shared
rflow consumers skip load.apply.batches --limit 3 --target shared
```

`rflow consumers reprocess NAME` starts a new generation in which every
retained version is pending, and kept, again.

## How removal works

Removal is the maintenance job `retention.runs` (the `retention` role; see
"Maintenance" in [Run workers on a shared deployment](shared-deployment.md)).
Where maintenance is automatic (a PostgreSQL target, by default), any idle
worker that holds the role claims it when it is due: while the policy sets a
rule, every 15 minutes, and again at once while work is left.

1. One step decides again, from the applied policy, which runs to remove and
   marks them `expiring`.
2. Later steps each delete at most `maintenance.max-items` rows (at most 256)
   of one expiring run: results, events and attempts first, the run itself
   last, which records the tombstone `removed`.

If a worker stops in the middle, the run stays `expiring` and the next worker
finishes it. The database refuses to delete any part of a run that is not
expiring, so nothing else can remove half a run.

A plan revision is kept while any run or flow names it. With `retention.plans`
set, the same job then removes a revision that only removed runs used, once
its rules let it go: `keep-for` counts from when its newest removed run
finished, `keep-last` keeps the newest N revisions of its flow. Without
`retention.plans` every revision is kept.

## A removed run

`rflow deploy inspect --run-id RUN` and `rflow retention explain RUN` answer an
expiring or removed run from its tombstone: its revision, flow, outcome, task
count, created and finished times, the rule that removed it and when. Neither
ever shows the rows that are left of a run being removed. Submitting a run
with a removed run id, or rerunning from a removed parent, is refused with
`RUN_EXPIRED` and writes nothing. Tombstones are kept.

A restored copy (`rflow restore copy`, `validate`, `activate`; see
[`rflow restore`](../../reference/cli/restore.md)) keeps the tombstones and the expired
values of its source: a removed run id is still `RUN_EXPIRED`, an expired value
still names the policy generation that let it go (`restore validate` counts
them in `expired` and does not treat them as damaged), and the applied
policy goes on removing runs and values on the activated copy.

## Archive runs before they are removed

Without a history destination a removed run keeps only its tombstone, and
`rflow project show` and `rflow project plan` warn `HISTORY_NOT_ARCHIVED`
while a `retention.runs` rule is set. Declare one to keep every removed
run's history:

```yaml title="rflow_project.yml"
destinations:
  archive:
    kind: history
    location: history
```

The `history.export` job (the `history` role; it deletes nothing, so it also
runs on a SQLite target, and a worker exports its runs before it exits)
writes every accepted outcome to Parquet batches and, once a run has
finished and all its outcomes are written, the run's manifest to a
`runs-<hex>.json` batch file in that directory. A run is removed only after
a batch holding its manifest is in place; until then `rflow retention
explain` shows `unexported_history`. The tombstone names the batch
(`archive_batch`), and `rflow deploy inspect --run-id RUN` of the removed run
adds `archive`: the run, each task's final state and each accepted outcome,
read from that one file (or, for an `s3://` destination, that one object).
Keep the directory or bucket: a removed run whose batch file is gone answers
`archive: {error: "HISTORY_BATCH_UNAVAILABLE"}`, one with other bytes
`HISTORY_BATCH_DIVERGED`, and a bucket the worker cannot reach or whose
keys are refused `HISTORY_DESTINATION_UNAVAILABLE`. `rflow history
export-engine DIR (--db PATH | --postgres)` runs the same export by hand;
for a bucket, pass `s3://BUCKET/PREFIX --object-store FILE`.

## Let old values go

Values can go long before their runs. `retention.values` removes the stored
value of a task output and keeps everything else: the run, the accepted
attempt and the output's head (its contract, size and digest).

```yaml title="rflow_project.yml"
retention:
  values:
    keep-for: 14d
    keep-last: 5
    store-expiry: 30d
```

| Rule | Keeps |
| --- | --- |
| `keep-for` | every value younger than this age, counted from its acceptance |
| `keep-last` | the values of the newest N finished runs of the same flow |
| `store-expiry` | nothing: an external value older than this is gone, because the artifact store expires its objects itself |

As with runs, the rules are a union and only rules written in the file count:
with no `retention.values` nothing expires. A value always stays while its
run is unfinished, pinned, or linked from a retained rerun, and while an
unfinished run holds it as an asset input slice (`pending_consumer`; only the
values that run took, not the rest of their run's), and while a consumer
has not consumed it (`unconsumed`). **Every value of
a task that writes an asset is kept**: until asset-version retention decides
which versions of an asset go, the deployment cannot tell an asset's current
value from an old one, so it keeps them all.

The maintenance job `retention.values` (the `retention` role) expires values
in bounded steps, every 15 minutes while a rule is set. An expired output
shows `expired` as its fault. A task that needs it does not start, and a
rerun that needs it is refused with `RERUN_INPUT_EXPIRED`, naming the
predecessor and the policy generation that let it go:

```sh
rflow rerun dag.py --parent r-2026-12-01 --from report --profile team.json
# RERUN_INPUT_EXPIRED: the value of predecessor extract in run r-2026-12-01 is
# expired (fault expired, value retention policy generation 4); include
# upstream to run its producer again, or restore it
rflow rerun dag.py --parent r-2026-12-01 --from report --upstream --profile team.json
```

To put the value back, give the exact bytes:

```sh
rflow artifact-restore extract value.bin --run-id r-2026-12-01 --profile team.json \
  --artifact-root /srv/rflow/artifacts
```

The copy is checked against the recorded size and digest first. An inline
value goes back into its output row (no store option is needed); an external
value's object is stored first. Either way the `expired` record is cleared and
the answer shows `"found": "expired", "restored": true`. The next
`retention.values` step expires the value again if the policy still lets it
go: pin the run (`rflow retention pin`) to keep it.

## Remove unreferenced artifacts

Objects in an artifact store that no value names any longer (expired values,
removed runs, uploads of attempts that never completed) stay until the orphan
sweep removes them. The sweep is **off by default**:

```yaml title="rflow_project.yml"
retention:
  orphans:
    sweep: true
    grace: 7d
```

The maintenance job `artifacts.sweep` is run by a worker with the
`retention` role and an artifact store (`--artifact-root` or
`--object-store`), at most hourly. One pass lists the store in pages. An
object that no unexpired output and no checkpoint names, and that the store
wrote more than `grace` ago, is **condemned**; a later pass, an hour or more
after, deletes it if nothing has named it in between. An object younger than
`grace` is never removed, whatever names it. One object named by two outputs
stays until both values expired. The store and prefix a deployment writes to
belong to that deployment: the sweep removes every object there that the
deployment does not name.

A task that completes with an object the sweep has condemned is told to store
it again: its worker confirms the object is in the store, records it, and the
completion goes through. If the object was already being deleted, the attempt
fails with `artifact_store` and its retry policy decides.

## Let old automation records go

Every evaluation of a schedule, sensor, condition, backfill or recovery
evaluator and every request it made stays in the deployment until a rule
lets it go:

```yaml title="rflow_project.yml"
retention:
  automation:
    evaluations:
      keep-last: 500
    requests:
      keep-for: 30d
```

The maintenance job `retention.automation` (the `retention` role) applies
the rules. `evaluations.keep-last` keeps each automation's newest
evaluations; a live automation's latest one always stays. An automation
that ended (removed from the project, a cancelled or completed backfill)
keeps only as many as the rule says, so `keep-last: 0` lets all of its
evaluations go, and with them, once its requests and members are gone, the
automation itself. While a history destination is
applied, an evaluation is removed only once the history export has written
it to the destination, so the history holds every one. The export writes
each automation's evaluations in batches of 256 once that many are waiting
(an automation removed from the project writes the rest at once), so up to
that many more stay until the next batch. `rflow retention
explain-automation NAME` shows how far the automation's evaluations are
exported (`exported_evaluation`).
`requests.keep-for` lets a request go once it is older than that **and**
its run was removed. A request always stays while it is pending, while its
run (or the upstream run a condition saw, or the held run a recovery
evaluator judged) still exists, and while
its backfill is still running. A request of a schedule or an earlier
backfill also stays while a running backfill of the same flow compares its
keys against it (`reprocess`), so that backfill does not rerun a tick that
already ran, and a schedule's request stays until the schedule's automatic
backfill policy has looked at its tick, so the policy never takes a tick
that ran for a gap. Once an automation is removed from the
project and its runs are gone, its requests, its members and the automation
itself go too. With no rule nothing goes.

A removed request does not let its tick run again: a submit of a
schedule's run `NAME:TICK` for a tick the schedule has already evaluated is
refused with `RUN_EXPIRED`.

See why an automation's requests stay:

```sh
rflow retention explain-automation nightly --profile team.json
```

Each request is listed as `kept`, with a reason (`pending`, `run_exists`,
`upstream_exists`, `live_backfill`, `backfill_source`, `fill_pending`,
`keep_for`, `no_rule`), or `due`.

## Clean up a local deployment

Maintenance that deletes runs on its own only where the target's
`auto-maintenance` is on. It is derived **off for a SQLite target** and on
for a PostgreSQL target. On a SQLite target, `rflow run --target` and `flow
worker` still run your tasks, export catalogs and emit lineage, but no
worker removes a worker registration, a run, a value, an artifact or an
older catalog generation, however long it runs. While the project sets a
`retention.runs` or `retention.values` rule, `rflow project plan` on such a
target warns `RETENTION_ON_DEMAND`, naming the `rflow maintenance run`
command that applies it. `rflow run tasks.py` never
runs maintenance. A worker
started with declared roles (`--role maintenance`, `--role
maintenance:KIND` or a worker profile's `roles`) takes the jobs those roles
allow on either backend.

Clean up when you choose:

```sh
rflow maintenance run --target local --dry-run   # what would go; writes nothing
rflow maintenance run --target local             # remove it now
rflow maintenance run --target local --job retention.runs --json
```

`rflow maintenance run` takes the jobs that delete now, whether or not they
are due, under the same rules, guards and leases as a worker, and names what
it removed per job:

| Job | Removes, as the rules allow |
| --- | --- |
| `workers.reap` | worker registrations unseen for `retention.workers.idle` (default `1d`) that never ran an attempt |
| `retention.runs` | finished runs `retention.runs` no longer keeps, and with `retention.plans` the plan revisions only they used |
| `retention.values` | value bytes `retention.values` lets go (the head and its record stay) |
| `retention.automation` | automation evaluations and requests `retention.automation` lets go, and removed automations whose runs are gone |
| `artifacts.sweep` | with `retention.orphans.sweep: true`, unreferenced objects of the target's artifact store older than `retention.orphans.grace`: one run condemns them, a run an hour or more later deletes them |
| `catalog.export` | catalog generations beyond `retention.catalog.keep-generations` (default 2) in each catalog destination |

With no rule nothing goes: no `retention.runs` keeps every run, and the
orphan sweep is off by default. Pinned runs, runs a linked rerun uses and
unfinished runs stay, as above. `--dry-run` reports each job's `removed`
items (and the objects the sweep would condemn) and writes nothing. `--job
KIND` repeats to choose jobs; a job that deletes nothing (`lineage.emit`)
is refused with `MAINTENANCE_JOB`. The command also takes `--backend NAME`
or `--profile FILE` in place of `--target`, and `--artifact-root DIR` or
`--object-store CONFIG` for the sweep (a target's `artifacts`, local or s3,
is used by default).

To have a SQLite target clean up on its own, set it on the target:

```yaml title="rflow_project.yml"
targets:
  local:
    backend: {sqlite: .rflow/local.db}
    auto-maintenance: true
```

and apply the project. `auto-maintenance: false` turns automatic cleanup off
for a PostgreSQL target. `rflow project show` and `rflow maintenance status`
report the value and whether it is derived or explicit.
